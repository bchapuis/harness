//! Conformance: robustness to hostile input (actor §3.4 rule 4, and actor-cluster §4 on framing). Decoding bad
//! bytes is reported as `Serialization`, never a panic; the receive loop
//! survives hostile frames a well-behaved peer would never send and keeps
//! serving legitimate traffic.

mod support;

use std::time::Duration;

use actor::ActorSystem;
use actor::CallError;
use actor::Codec;
use actor::Message;
use actor::NodeId;
use actor::host::ActorHost;
use actor_cluster::CallId;
use actor_cluster::Frame;
use actor_simulation::SimNetwork;
use actor_simulation::SimNode;
use actor_simulation::Simulation;
use support::Counter;
use support::Get;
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

/// Actor §3.4 item 5: bytes left over after the message refuse it, under the
/// codec that production runs too. A unit struct makes the case plain: it
/// encodes to nothing, so a decode that ignored the rest would accept anything
/// under its manifest.
#[test]
fn a_message_followed_by_more_bytes_is_refused_under_each_codec() {
    for codec in [Codec::Json, Codec::Postcard] {
        let sim = Simulation::new(3);
        let net = SimNetwork::new(&sim).codec(codec);
        let node_a = net.join(NodeId::new(1));
        let node_b = net.join(NodeId::new(2));
        let (padded, whole) = sim.block_on(async move {
            let counter = node_a.spawn(Counter::<SimNode>::new());
            let timeout = Duration::from_secs(5);
            let whole = codec.encode(&Get).unwrap();
            let padded = [whole.clone(), vec![b'1']].concat();
            let ask = |payload| node_b.remote_ask(counter.id(), Get::MANIFEST, payload, timeout);
            (ask(padded).await, ask(whole).await)
        });
        let name = codec.name();
        assert!(
            matches!(padded, Err(CallError::Serialization(_))),
            "{name}: {padded:?}"
        );
        assert!(whole.is_ok(), "{name}: {whole:?}");
    }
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
