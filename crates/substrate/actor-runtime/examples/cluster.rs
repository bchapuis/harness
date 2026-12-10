//! Three voters on loopback over mutual TLS: they join, one calls an actor on
//! another, and all three depart.
//!
//! ```text
//! cargo run -p actor-runtime --example cluster
//! ```

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use actor_cluster::DowningPolicy;
use actor_cluster::LeaderMode;
use actor_cluster::MembershipMode;
use actor_cluster::RaftConfig;
use actor_cluster::SwimConfig;
use actor_core::Actor;
use actor_core::ActorSystem;
use actor_core::Ctx;
use actor_core::Handler;
use actor_core::HandlerRegistry;
use actor_core::Manifest;
use actor_core::Message;
use actor_core::NodeId;
use actor_runtime::Encryption;
use actor_runtime::JoinOptions;
use actor_runtime::TcpCluster;
use actor_runtime::TlsConfig;
use actor_serialization::Codec;
use serde::Deserialize;
use serde::Serialize;
use tokio_rustls::rustls::pki_types::PrivateKeyDer;
use tokio_rustls::rustls::pki_types::PrivatePkcs8KeyDer;
use tokio_rustls::rustls::pki_types::ServerName;

#[derive(Serialize, Deserialize)]
struct Greet(String);
impl Message for Greet {
    type Reply = String;
    const MANIFEST: Manifest = Manifest::new("example.Greet");
}

struct Greeter;
impl Actor for Greeter {
    type System = TcpCluster;
    fn register(r: &mut HandlerRegistry<Self>) {
        r.accept::<Greet>();
    }
}
impl Handler<Greet> for Greeter {
    async fn handle(&mut self, msg: Greet, _ctx: &Ctx<Self>) -> String {
        format!("Hello, {}!", msg.0)
    }
}

/// A CA made on the spot, and one certificate from it that every node
/// presents. A deployment loads its own.
fn tls() -> TlsConfig {
    const NAME: &str = "cluster.local";
    let mut ca = rcgen::CertificateParams::new(Vec::new()).unwrap();
    ca.is_ca = rcgen::IsCa::Ca(rcgen::BasicConstraints::Unconstrained);
    let ca_key = rcgen::KeyPair::generate().unwrap();
    let ca = ca.self_signed(&ca_key).unwrap();
    let key = rcgen::KeyPair::generate().unwrap();
    let cert = rcgen::CertificateParams::new(vec![NAME.to_string()])
        .unwrap()
        .signed_by(&key, &ca, &ca_key)
        .unwrap();
    TlsConfig::mutual(
        ca.der().clone(),
        cert.der().clone(),
        PrivateKeyDer::Pkcs8(PrivatePkcs8KeyDer::from(key.serialize_der())),
        ServerName::try_from(NAME).unwrap(),
    )
    .unwrap()
}

/// Voter `id` of three, listening on `127.0.0.1:7000 + id - 1`.
async fn node(id: u64, tls: TlsConfig) -> Result<TcpCluster, String> {
    actor_runtime::join(JoinOptions {
        node: NodeId::new(id),
        voters: 3,
        peer_hosts: BTreeMap::new(),
        clients: BTreeMap::new(),
        bind_host: "127.0.0.1".to_string(),
        advertise_host: None,
        port_base: 7000,
        secret: "example".to_string(),
        codec: Codec::Json,
        events: Arc::new(()),
        encryption: Encryption::MutualTls(tls),
        // The Raft state stays in memory here. A deployment sets
        // `raft.storage` to `FileRaftWAL::factory(dir)`.
        membership: Box::new(|roster| {
            MembershipMode::Leader(LeaderMode {
                swim: SwimConfig::default(),
                raft: RaftConfig::new(roster.to_vec()),
                downing: DowningPolicy::Conservative,
            })
        }),
    })
    .await
}

#[tokio::main]
async fn main() -> Result<(), String> {
    let tls = tls();
    let mut nodes = Vec::new();
    for id in 1..=3 {
        nodes.push(node(id, tls.clone()).await?);
    }
    actor_runtime::wait_for_cluster(&nodes[0], Duration::from_secs(15)).await;

    // The same call whether the greeter is local or, as here, on another node.
    let greeter = nodes[2].spawn(Greeter);
    let remote = nodes[0].resolve::<Greeter>(greeter.id().clone());
    let reply = remote.ask(Greet("cluster".to_string())).await;
    println!("node 1 asked the greeter on node 3: {reply:?}");

    // These nodes lead no shards, so there is nothing to hand off.
    for node in &nodes {
        actor_runtime::depart(node, async { 0 }).await;
    }
    Ok(())
}
