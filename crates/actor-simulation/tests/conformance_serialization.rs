//! Conformance: serialization & dispatch (spec §7, §3.4, §14); the dispatch
//! registry is the deserialization allowlist. Every case goes through the
//! inbound path a peer's envelope takes: encode → registry lookup →
//! decode/enqueue → handler runs → reply encoded → decoded back.

mod support;

use std::sync::Arc;
use std::time::Duration;

use actor_cluster::Authorizer;
use actor_core::ActorId;
use actor_core::ActorSystem;
use actor_core::CallError;
use actor_core::Manifest;
use actor_core::Message;
use actor_core::NodeId;
use actor_simulation::SimNetwork;
use actor_simulation::SimNode;
use actor_simulation::Simulation;
use support::Counter;
use support::Get;
use support::Greet;
use support::Greeter;
use support::Inc;

/// An authorizer that rejects exactly one message manifest (spec cluster §3.6).
struct Deny(&'static str);
impl Authorizer for Deny {
    fn authorize(&self, _peer: NodeId, _recipient: &ActorId, manifest: &str) -> bool {
        manifest != self.0
    }
}

#[test]
fn the_dispatch_registry_is_an_allowlist() {
    // A registered manifest is delivered. Any other is `Unhandled`, whether
    // another actor type accepts it (`conf.Get`) or none does: no off-list
    // type is built from network bytes (spec §3.4, §14, invariant #8).
    let (sim, net) = support::cluster(4, None);
    let node_a = net.join(NodeId::new(1));
    let node_b = net.join(NodeId::new(2));

    let (greet, get, unknown) = sim.block_on(async move {
        let greeter = node_a.spawn(Greeter::<SimNode>::new("Hello"));
        let codec = node_b.codec();
        let within = Duration::from_secs(5);
        let greet = Greet {
            name: "world".into(),
        };
        let ask = |manifest, payload| node_b.remote_ask(greeter.id(), manifest, payload, within);
        (
            ask(Greet::MANIFEST, codec.encode(&greet).unwrap()).await,
            ask(Get::MANIFEST, codec.encode(&Get).unwrap()).await,
            ask(Manifest::new("totally.Unknown"), b"{}".to_vec()).await,
        )
    });

    assert!(
        greet.is_ok(),
        "a registered manifest is delivered: {greet:?}"
    );
    assert_eq!(get, Err(CallError::Unhandled));
    assert_eq!(unknown, Err(CallError::Unhandled));
}

#[test]
fn an_unauthorized_ask_is_rejected_as_a_system_failure() {
    // The authorizer denies `conf.Get`; the call is rejected as a system failure
    // and never reaches the actor (spec cluster §3.6).
    let sim = Simulation::new(1);
    let net = SimNetwork::new(&sim).with_authorizer(Arc::new(Deny("conf.Get")));
    let node_a = net.join(NodeId::new(1));
    let node_b = net.join(NodeId::new(2));

    let outcome = sim.block_on(async move {
        let counter = node_b.spawn(Counter::<SimNode>::new());
        node_a
            .resolve::<Counter<SimNode>>(counter.id().clone())
            .ask(Get)
            .await
    });
    assert!(
        matches!(outcome, Err(CallError::System(_))),
        "an unauthorized ask is a system failure, got {outcome:?}",
    );
}

#[test]
fn an_authorized_message_is_delivered_a_denied_one_is_not() {
    // The authorizer denies `conf.Inc` but permits `conf.Get`. The denied `tell`
    // is dropped at the recipient (never applied); the permitted `ask` succeeds.
    let sim = Simulation::new(2);
    let net = SimNetwork::new(&sim).with_authorizer(Arc::new(Deny("conf.Inc")));
    let node_a = net.join(NodeId::new(1));
    let node_b = net.join(NodeId::new(2));

    let count = sim.block_on(async move {
        let counter = node_b.spawn(Counter::<SimNode>::new());
        let remote = node_a.resolve::<Counter<SimNode>>(counter.id().clone());
        remote.tell(Inc).await.unwrap(); // denied at B → dropped, never applied
        remote.ask(Get).await // permitted
    });
    assert_eq!(count, Ok(0), "the denied Inc never reached the actor");
}

// Codec agreement at the association handshake (spec §3.4 #2, cluster §9.1) is a property
// of the real transport's handshake, which the in-memory simulator does not have
// (it routes frames directly, and only the payload exercises the wire codec:
// spec §11). It is covered against the production TCP transport by
// `actor-runtime`'s `a_codec_disagreement_is_rejected_at_the_handshake`.

#[test]
fn message_round_trips_through_the_dispatch_registry() {
    let (sim, net) = support::cluster(0, None);
    let node_a = net.join(NodeId::new(1));
    let node_b = net.join(NodeId::new(2));

    let reply = sim.block_on(async move {
        let greeter = node_a.spawn(Greeter::<SimNode>::new("Hello"));
        let codec = node_b.codec();
        let payload = codec
            .encode(&Greet {
                name: "world".into(),
            })
            .unwrap();

        // Inbound path: look up the manifest, decode, enqueue, route the reply.
        let bytes = node_b
            .remote_ask(
                greeter.id(),
                Greet::MANIFEST,
                payload,
                Duration::from_secs(5),
            )
            .await
            .unwrap();
        codec.decode::<String>(&bytes).unwrap()
    });

    assert_eq!(reply, "Hello, world!");
}

#[test]
fn a_remote_ask_with_an_undecodable_payload_is_a_serialization_error() {
    // The receiving node fails to decode the payload; the caller must learn
    // that as `Serialization` (spec §8.2), not as a `DeadLetter` from a reply
    // channel the receiver let drop.
    let (sim, net) = support::cluster(3, None);
    let node_a = net.join(NodeId::new(1));
    let node_b = net.join(NodeId::new(2));

    let outcome = sim.block_on(async move {
        let greeter = node_a.spawn(Greeter::<SimNode>::new("Hello"));
        node_b
            .remote_ask(
                greeter.id(),
                Greet::MANIFEST,
                b"not valid json".to_vec(),
                Duration::from_secs(5),
            )
            .await
    });

    assert!(
        matches!(outcome, Err(CallError::Serialization(_))),
        "an undecodable payload must surface as Serialization, got {outcome:?}",
    );
}
