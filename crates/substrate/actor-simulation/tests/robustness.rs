//! Conformance: robustness to hostile input (actor §3.4 rule 4, and actor-cluster §4 on framing). Decoding bad
//! bytes is reported as `Serialization`, never a panic; the receive loop
//! survives hostile frames a well-behaved peer would never send and keeps
//! serving legitimate traffic.

mod support;

use std::time::Duration;

use actor::ActorSystem;
use actor::CallError;
use actor::Message;
use actor::NodeId;
use actor_cluster::CallId;
use actor_cluster::Frame;
use actor_simulation::SimNode;
use support::Greet;
use support::Greeter;

#[test]
fn decode_failure_is_serialization_and_the_actor_keeps_serving() {
    let (sim, net) = support::cluster(1, None);
    let node_a = net.join(NodeId::new(1));
    let node_b = net.join(NodeId::new(2));
    let (garbage, good) = sim.block_on(async move {
        let greeter = node_a.spawn(Greeter::<SimNode>::new("Hello"));
        let codec = node_b.codec();
        let timeout = Duration::from_secs(5);

        // Garbage bytes for a registered manifest must be rejected, not panic.
        let garbage = node_b
            .remote_ask(
                greeter.id(),
                Greet::MANIFEST,
                b"not json at all".to_vec(),
                timeout,
            )
            .await;

        // The actor still serves a well-formed message afterwards.
        let payload = codec
            .encode(&Greet {
                name: "world".into(),
            })
            .unwrap();
        let reply = node_b
            .remote_ask(greeter.id(), Greet::MANIFEST, payload, timeout)
            .await
            .unwrap();
        let good = codec.decode::<String>(&reply).unwrap();

        (garbage, good)
    });

    assert!(matches!(garbage, Err(CallError::Serialization(_))));
    assert_eq!(good, "Hello, world!");
}

#[test]
fn the_receive_loop_survives_hostile_frames() {
    let (sim, net) = support::cluster(2, None);
    let node_a = net.join(NodeId::new(1));
    let node_b = net.join(NodeId::new(2));
    let greeter = node_a.spawn(Greeter::<SimNode>::new("Hello"));
    let id = greeter.id().clone();

    // Frames a well-behaved peer would never send, from a stranger node.
    let stranger = NodeId::new(99);
    net.inject(
        stranger,
        NodeId::new(1),
        Frame::Envelope {
            recipient: id.clone(),
            manifest: "conf.Greet".to_string(),
            correlation: Some(CallId(7)),
            payload: b"not json".to_vec(),
        },
    );
    net.inject(
        stranger,
        NodeId::new(1),
        Frame::Envelope {
            recipient: id.clone(),
            manifest: "totally.unknown".to_string(),
            correlation: Some(CallId(8)),
            payload: b"{}".to_vec(),
        },
    );

    // A legitimate call after the hostile burst still succeeds (the node and its
    // receive loop survived: actor §3.4 rule 4).
    let reply = sim.block_on(async move {
        node_b
            .resolve::<Greeter<SimNode>>(id)
            .ask(Greet {
                name: "world".into(),
            })
            .await
    });
    assert_eq!(reply, Ok("Hello, world!".to_string()));
}
