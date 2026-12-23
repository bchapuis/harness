//! Real nodes on loopback sockets (actor-cluster §3.1, §3.4, §4, §10).
//!
//! The simulator decides the protocol, and it has no sockets, no bytes on a
//! wire, and no disk. These tests cover what is left: dialing, the handshake,
//! framing, stopping, and a voter's restart. They run in real time, so they
//! wait for a state instead of assuming when it arrives.

use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::net::SocketAddr;
use std::time::Duration;

use actor::Actor;
use actor::ActorId;
use actor::ActorSystem;
use actor::BoxError;
use actor::CallError;
use actor::Ctx;
use actor::Handler;
use actor::HandlerRegistry;
use actor::Manifest;
use actor::Message;
use actor::NodeId;
use actor::Path;
use actor::StopReason;
use actor::Terminated;
use actor_cluster::ClusterConfig;
use actor_cluster::ClusterSystem;
use actor_cluster::DowningPolicy;
use actor_cluster::EntryPayload;
use actor_cluster::GossipMode;
use actor_cluster::GroupId;
use actor_cluster::LeaderMode;
use actor_cluster::MemberStatus;
use actor_cluster::MembershipCommand;
use actor_cluster::MembershipMode;
use actor_cluster::RaftConfig;
use actor_cluster::RaftConsensus;
use actor_cluster::Reachability;
use actor_cluster::SwimConfig;
use actor_runtime::Encryption;
use actor_runtime::FileRaftStorage;
use actor_runtime::OsEntropy;
use actor_runtime::TcpCluster;
use actor_runtime::TcpConfig;
use actor_runtime::TcpTransport;
use actor_runtime::TlsConfig;
use actor_runtime::TokioClock;
use actor_runtime::TokioSpawner;
use actor_serialization::Codec;
use serde::Deserialize;
use serde::Serialize;
use tokio::io::AsyncReadExt;
use tokio::io::AsyncWriteExt;
use tokio::net::TcpListener;
use tokio::net::TcpStream;
use tokio::sync::mpsc;
use tokio::time::sleep;
use tokio::time::timeout;
use tokio_rustls::rustls::pki_types::PrivateKeyDer;
use tokio_rustls::rustls::pki_types::PrivatePkcs8KeyDer;
use tokio_rustls::rustls::pki_types::ServerName;

const A: NodeId = NodeId::new(1);
const B: NodeId = NodeId::new(2);
const C: NodeId = NodeId::new(3);
const SECRET: &str = "test-cluster";

// --- Nodes ---

async fn bind() -> (TcpListener, SocketAddr) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    (listener, addr)
}

/// The plaintext JSON config of `node`, which is one of `peers`.
fn config(node: NodeId, peers: &BTreeMap<NodeId, SocketAddr>) -> TcpConfig {
    TcpConfig {
        node,
        advertise_addr: peers[&node],
        peers: peers.clone(),
        codec: Codec::Json,
        cluster_secret: Some(SECRET.to_string()),
        allowlist: None,
        encryption: Encryption::PlaintextTrusted,
    }
}

fn start(config: TcpConfig, listener: TcpListener, membership: MembershipMode) -> TcpCluster {
    let (node, codec) = (config.node, config.codec);
    let (transport, inbound) = TcpTransport::start(config, listener);
    let config = ClusterConfig {
        codec,
        membership,
        ..ClusterConfig::default()
    };
    ClusterSystem::start(
        node,
        TokioClock,
        OsEntropy,
        TokioSpawner::current(),
        transport,
        inbound,
        config,
    )
}

/// A fixed roster with no detector.
fn fixed() -> MembershipMode {
    MembershipMode::Static { detector: None }
}

/// A detector quick enough for a test.
fn swim() -> SwimConfig {
    SwimConfig {
        probe_interval: Duration::from_millis(100),
        rtt: Duration::from_millis(100),
        suspect_timeout: Duration::from_millis(400),
        ..SwimConfig::default()
    }
}

/// Nodes A and B, each knowing the other, after `tune` has adjusted each
/// config.
async fn pair_with(
    tune_a: impl FnOnce(&mut TcpConfig),
    tune_b: impl FnOnce(&mut TcpConfig),
    membership: MembershipMode,
) -> (TcpCluster, TcpCluster) {
    let (listener_a, addr_a) = bind().await;
    let (listener_b, addr_b) = bind().await;
    let peers = BTreeMap::from([(A, addr_a), (B, addr_b)]);
    let (mut config_a, mut config_b) = (config(A, &peers), config(B, &peers));
    tune_a(&mut config_a);
    tune_b(&mut config_b);
    let a = start(config_a, listener_a, membership.clone());
    let b = start(config_b, listener_b, membership);
    a.add_member(B);
    b.add_member(A);
    (a, b)
}

async fn pair() -> (TcpCluster, TcpCluster) {
    pair_with(|_| {}, |_| {}, fixed()).await
}

/// Mutual TLS under a fresh authority that no other call's certificates trust.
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

/// Poll `reached` until it holds.
async fn wait_until(what: &str, mut reached: impl FnMut() -> bool) {
    for _ in 0..300 {
        if reached() {
            return;
        }
        sleep(Duration::from_millis(50)).await;
    }
    panic!("timed out waiting for {what}");
}

// --- Actors ---

#[derive(Serialize, Deserialize)]
struct Greet(String);
impl Message for Greet {
    type Reply = String;
    const MANIFEST: Manifest = Manifest::new("rt.Greet");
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

/// Ask a greeter on `to` from `from`. An ask that hangs fails the test.
async fn greet(from: &TcpCluster, to: &TcpCluster, name: &str) -> Result<String, CallError> {
    let greeter = from.resolve::<Greeter>(to.spawn(Greeter).id().clone());
    timeout(
        Duration::from_secs(10),
        greeter.ask(Greet(name.to_string())),
    )
    .await
    .expect("an ask never hangs")
}

/// Asks from `from` to `node` fail `Unreachable`, once the first dial has
/// failed: until then a send is only queued.
async fn assert_unreachable(from: &TcpCluster, node: NodeId) {
    let ghost = from.resolve::<Greeter>(ActorId::new(node, Path::new("/user/ghost"), 1));
    let greet = || Greet("x".to_string());
    timeout(Duration::from_secs(5), async {
        while ghost.tell(greet()).await.is_ok() {
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the dial fails");
    let reply = timeout(Duration::from_secs(1), ghost.ask(greet())).await;
    assert_eq!(reply, Ok(Err(CallError::Unreachable)), "at once");
}

fn hello(name: &str) -> Result<String, CallError> {
    Ok(format!("Hello, {name}!"))
}

// --- Calls ---

#[tokio::test]
async fn an_ask_crosses_the_wire_and_back() {
    let (a, b) = pair().await;
    assert_eq!(greet(&a, &b, "world").await, hello("world"));
}

#[derive(Serialize, Deserialize)]
struct Seq(u64);
impl Message for Seq {
    type Reply = ();
    const MANIFEST: Manifest = Manifest::new("rt.Seq");
}

struct Recorder(mpsc::UnboundedSender<u64>);
impl Actor for Recorder {
    type System = TcpCluster;
    fn register(r: &mut HandlerRegistry<Self>) {
        r.accept::<Seq>();
    }
}
impl Handler<Seq> for Recorder {
    async fn handle(&mut self, msg: Seq, _ctx: &Ctx<Self>) {
        let _ = self.0.send(msg.0);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn tells_to_one_actor_arrive_in_the_order_sent() {
    let (a, b) = pair().await;
    let (seen, mut arrivals) = mpsc::unbounded_channel();
    let recorder = a.resolve::<Recorder>(b.spawn(Recorder(seen)).id().clone());
    for i in 0..100 {
        recorder.tell(Seq(i)).await.unwrap();
    }
    for i in 0..100 {
        let arrival = timeout(Duration::from_secs(5), arrivals.recv()).await;
        assert_eq!(arrival, Ok(Some(i)));
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn asks_racing_to_dial_one_peer_all_get_their_reply() {
    let (a, b) = pair().await;
    let greeter = a.resolve::<Greeter>(b.spawn(Greeter).id().clone());
    let asks: Vec<_> = (0..64)
        .map(|i| {
            let greeter = greeter.clone();
            tokio::spawn(async move { greeter.ask(Greet(i.to_string())).await })
        })
        .collect();
    for (i, ask) in asks.into_iter().enumerate() {
        let reply = timeout(Duration::from_secs(10), ask)
            .await
            .expect("an ask never hangs")
            .expect("the ask ran");
        assert_eq!(reply, hello(&i.to_string()));
    }
}

#[tokio::test]
async fn a_peer_with_no_listener_or_no_known_address_is_unreachable() {
    let (listener, addr) = bind().await;
    let (gone, gone_addr) = bind().await;
    drop(gone);
    let a = start(
        config(A, &BTreeMap::from([(A, addr), (B, gone_addr)])),
        listener,
        fixed(),
    );
    for node in [B, C] {
        assert_unreachable(&a, node).await;
    }
}

#[tokio::test]
async fn a_node_reaches_a_peer_it_learns_only_through_gossip() {
    // A knows everyone. B and C know only A, and learn each other from it.
    let (listener_a, addr_a) = bind().await;
    let (listener_b, addr_b) = bind().await;
    let (listener_c, addr_c) = bind().await;
    let all = BTreeMap::from([(A, addr_a), (B, addr_b), (C, addr_c)]);
    let _a = start(config(A, &all), listener_a, fixed());
    let b = start(
        config(B, &BTreeMap::from([(A, addr_a), (B, addr_b)])),
        listener_b,
        fixed(),
    );
    let c = start(
        config(C, &BTreeMap::from([(A, addr_a), (C, addr_c)])),
        listener_c,
        fixed(),
    );

    let greeter = b.resolve::<Greeter>(c.spawn(Greeter).id().clone());
    for _ in 0..200 {
        match greeter.ask(Greet("world".to_string())).await {
            Err(CallError::Unreachable) => sleep(Duration::from_millis(50)).await,
            reply => return assert_eq!(reply, hello("world")),
        }
    }
    panic!("B never learned where C listens");
}

#[derive(Clone, Serialize, Deserialize)]
struct Stop;
impl Message for Stop {
    type Reply = ();
    const MANIFEST: Manifest = Manifest::new("rt.Stop");
}

struct Stoppable;
impl Actor for Stoppable {
    type System = TcpCluster;
    fn register(r: &mut HandlerRegistry<Self>) {
        r.accept::<Stop>();
    }
}
impl Handler<Stop> for Stoppable {
    async fn handle(&mut self, _msg: Stop, ctx: &Ctx<Self>) {
        ctx.stop();
    }
}

struct Watcher {
    target: ActorId,
    terminations: mpsc::UnboundedSender<()>,
}
impl Actor for Watcher {
    type System = TcpCluster;
    async fn started(&mut self, ctx: &Ctx<Self>) -> Result<(), BoxError> {
        ctx.watch(&self.target);
        Ok(())
    }
}
impl Handler<Terminated> for Watcher {
    async fn handle(&mut self, _signal: Terminated, _ctx: &Ctx<Self>) {
        let _ = self.terminations.send(());
    }
}

/// The death-watch frames cross a real wire only here.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_remote_watch_fires_once_when_its_target_stops() {
    let (a, b) = pair().await;
    let target = a.resolve::<Stoppable>(b.spawn(Stoppable).id().clone());
    let (terminations, mut seen) = mpsc::unbounded_channel();
    a.spawn(Watcher {
        target: target.id().clone(),
        terminations,
    });

    target.tell(Stop).await.unwrap();
    let first = timeout(Duration::from_secs(5), seen.recv()).await;
    assert_eq!(first, Ok(Some(())));
    sleep(Duration::from_millis(300)).await;
    assert!(seen.try_recv().is_err(), "a second termination arrived");
}

// --- The handshake ---

#[tokio::test]
async fn mutual_tls_carries_traffic() {
    let tls = tls();
    let encrypt = |config: &mut TcpConfig| config.encryption = Encryption::MutualTls(tls.clone());
    let (a, b) = pair_with(encrypt, encrypt, fixed()).await;
    assert_eq!(greet(&a, &b, "world").await, hello("world"));
}

/// Nodes whose configs differ as `tune_a` and `tune_b` say never associate.
async fn assert_refused(tune_a: impl FnOnce(&mut TcpConfig), tune_b: impl FnOnce(&mut TcpConfig)) {
    let (a, _b) = pair_with(tune_a, tune_b, fixed()).await;
    assert_unreachable(&a, B).await;
}

#[tokio::test]
async fn a_wrong_cluster_secret_is_rejected() {
    assert_refused(|_| {}, |b| b.cluster_secret = Some("another".to_string())).await;
}

#[tokio::test]
async fn a_node_with_a_secret_and_one_without_refuse_each_other() {
    assert_refused(|_| {}, |b| b.cluster_secret = None).await;
    assert_refused(|a| a.cluster_secret = None, |_| {}).await;
}

#[tokio::test]
async fn two_nodes_without_a_secret_associate() {
    let without = |config: &mut TcpConfig| config.cluster_secret = None;
    let (a, b) = pair_with(without, without, fixed()).await;
    assert_eq!(greet(&a, &b, "world").await, hello("world"));
}

#[tokio::test]
async fn a_codec_disagreement_is_rejected_at_the_handshake() {
    assert_refused(|_| {}, |b| b.codec = Codec::Postcard).await;
}

#[tokio::test]
async fn a_node_outside_the_allowlist_is_rejected() {
    assert_refused(|a| a.allowlist = Some(BTreeSet::from([A])), |_| {}).await;
}

#[tokio::test]
async fn an_untrusted_certificate_is_rejected() {
    assert_refused(
        |a| a.encryption = Encryption::MutualTls(tls()),
        |b| b.encryption = Encryption::MutualTls(tls()),
    )
    .await;
}

/// The node dropped its end: a read ends at once instead of blocking.
async fn assert_closed(socket: &mut TcpStream, what: &str) {
    let mut byte = [0];
    let read = timeout(Duration::from_secs(10), socket.read(&mut byte))
        .await
        .unwrap_or_else(|_| panic!("{what}: the connection stayed open"));
    assert!(matches!(read, Ok(0) | Err(_)), "{what}: the node answered");
}

#[tokio::test]
async fn a_peer_that_never_says_hello_is_dropped() {
    let (listener, addr) = bind().await;
    let _a = start(config(A, &BTreeMap::from([(A, addr)])), listener, fixed());
    let mut silent = TcpStream::connect(addr).await.unwrap();
    // After the node's five-second handshake limit.
    assert_closed(&mut silent, "a silent peer").await;
}

// --- Framing ---

/// Write one message the way the transport frames it: a `u32` big-endian
/// length, then the bytes.
async fn write_record(socket: &mut TcpStream, bytes: &[u8]) {
    socket.write_u32(bytes.len() as u32).await.unwrap();
    socket.write_all(bytes).await.unwrap();
}

/// Dial `addr` as `node` and complete the handshake by hand, so the caller
/// can then write what the transport itself never would.
async fn handshake(addr: SocketAddr, node: u64) -> TcpStream {
    let mut socket = TcpStream::connect(addr).await.unwrap();
    let hello = serde_json::json!({
        "version": actor_cluster::WIRE.version(),
        "node": node,
        "advertise_addr": "127.0.0.1:1",
        "codec_name": "json",
        "cluster_secret": SECRET,
    });
    write_record(&mut socket, &serde_json::to_vec(&hello).unwrap()).await;
    let len = socket.read_u32().await.expect("the node says hello back");
    socket.read_exact(&mut vec![0; len as usize]).await.unwrap();
    socket
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_malformed_frame_ends_its_association_and_not_the_node() {
    let mut addr = None;
    let (a, b) = pair_with(|a| addr = Some(a.advertise_addr), |_| {}, fixed()).await;
    let addr = addr.expect("A's address");
    assert_eq!(greet(&b, &a, "before").await, hello("before"));

    let mut undecodable = handshake(addr, 3).await;
    write_record(&mut undecodable, b"not a frame at all").await;
    assert_closed(&mut undecodable, "an undecodable frame").await;

    let mut oversized = handshake(addr, 4).await;
    oversized.write_u32(32 * 1024 * 1024).await.unwrap();
    assert_closed(&mut oversized, "a length past the 16 MiB limit").await;

    assert_eq!(greet(&b, &a, "after").await, hello("after"));
}

// --- Stopping and restarting ---

/// A singleton instance that reports its end.
struct Hosted(mpsc::UnboundedSender<StopReason>);
impl Actor for Hosted {
    type System = TcpCluster;
    fn register(r: &mut HandlerRegistry<Self>) {
        r.accept::<Stop>();
    }
    async fn stopped(self, reason: StopReason) {
        let _ = self.0.send(reason);
    }
}
impl Handler<Stop> for Hosted {
    async fn handle(&mut self, _msg: Stop, ctx: &Ctx<Self>) {
        ctx.stop();
    }
}

/// cluster-utilities §5 item 5: the runtime's stop returns only once the
/// singleton instance this node hosts has ended through its stop message.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn stop_returns_after_the_hosted_singleton_ends() {
    let (listener, addr) = bind().await;
    let node = start(config(A, &BTreeMap::from([(A, addr)])), listener, fixed());
    let (ended, mut seen) = mpsc::unbounded_channel();
    let proxy = node.singleton("rt-singleton", move || Hosted(ended.clone()), Stop);
    wait_until("the singleton to activate", || proxy.resolve().is_some()).await;

    timeout(
        Duration::from_secs(20),
        actor_runtime::stop(&node, async { 0 }),
    )
    .await
    .expect("stop returns");
    assert_eq!(
        seen.try_recv().ok(),
        Some(StopReason::Stopped),
        "the instance ended through its stop message before stop returned"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_stopped_node_frees_its_port_and_is_seen_unreachable_not_down() {
    let detecting = MembershipMode::Gossip(GossipMode {
        swim: swim(),
        downing: DowningPolicy::Conservative,
    });
    let mut addr_b = None;
    let (a, b) = pair_with(|_| {}, |b| addr_b = Some(b.advertise_addr), detecting).await;
    let addr_b = addr_b.expect("B's address");
    assert_eq!(greet(&a, &b, "world").await, hello("world"));

    b.stop();
    wait_until("A to see B unreachable", || {
        a.membership().reachability(B) == Some(Reachability::Unreachable)
    })
    .await;
    assert!(!a.membership().is_down(B));
    wait_until("B's port to be free", || {
        std::net::TcpListener::bind(addr_b).is_ok()
    })
    .await;
}

/// A Raft configuration for voters A, B, and C over stores under `data`.
fn file_raft(data: &std::path::Path) -> RaftConfig {
    let mut raft = RaftConfig::new(vec![A, B, C]);
    raft.election_timeout = Duration::from_millis(500);
    raft.heartbeat_interval = Duration::from_millis(100);
    raft.storage = FileRaftStorage::factory(data.to_path_buf());
    raft
}

/// Start voter `node` on `listener`, with every other peer in its view.
fn voter(
    node: NodeId,
    listener: TcpListener,
    raft: &RaftConfig,
    peers: &BTreeMap<NodeId, SocketAddr>,
) -> TcpCluster {
    let mode = MembershipMode::Leader(LeaderMode {
        swim: swim(),
        raft: raft.clone(),
        downing: DowningPolicy::Conservative,
    });
    let system = start(config(node, peers), listener, mode);
    for &peer in peers.keys().filter(|peer| **peer != node) {
        system.add_member(peer);
    }
    system
}

/// The kernel takes connections to C's port and nothing answers them, as when a
/// host swallows packets. A leader whose beats waited on C would miss B's
/// election timeout.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_voter_that_never_answers_costs_the_other_two_no_election() {
    let data = tempfile::tempdir().unwrap();
    let mut raft = file_raft(data.path());
    // Well under the five seconds a dial takes to give up, and well over what
    // a busy machine delays a beat.
    raft.election_timeout = Duration::from_secs(2);
    let (listener_a, addr_a) = bind().await;
    let (listener_b, addr_b) = bind().await;
    let (_silent, addr_c) = bind().await;
    let peers = BTreeMap::from([(A, addr_a), (B, addr_b), (C, addr_c)]);
    let a = voter(A, listener_a, &raft, &peers);
    let b = voter(B, listener_b, &raft, &peers);
    let led = || {
        a.leading_term(GroupId::CONTROL)
            .or(b.leading_term(GroupId::CONTROL))
    };
    wait_until("a leader", || led().is_some()).await;
    // Past the first handshake's five seconds, when a dial starts again.
    let term = led();
    for _ in 0..80 {
        sleep(Duration::from_millis(100)).await;
        assert_eq!(led(), term, "leadership moved");
    }
    assert_eq!(a.drain(C).await, Ok(()));
}

/// Listen on `addr` again, once the stopped node that held it has let go.
async fn rebind(addr: SocketAddr) -> TcpListener {
    for _ in 0..100 {
        if let Ok(listener) = TcpListener::bind(addr).await {
            return listener;
        }
        sleep(Duration::from_millis(50)).await;
    }
    panic!("{addr} is still taken");
}

/// The documented rolling restart: every voter in turn stops the way the
/// binaries do and starts again under the same id. A stop is not a leave
/// (actor-cluster §5.3), so each comes back up, still a voter.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_rolling_restart_keeps_every_member_and_voter() {
    let data = tempfile::tempdir().unwrap();
    let raft = file_raft(data.path());
    let mut peers = BTreeMap::new();
    let mut listeners = Vec::new();
    for node in [A, B, C] {
        let (listener, addr) = bind().await;
        peers.insert(node, addr);
        listeners.push((node, listener));
    }
    let mut nodes: BTreeMap<NodeId, TcpCluster> = listeners
        .into_iter()
        .map(|(node, listener)| (node, voter(node, listener, &raft, &peers)))
        .collect();
    let whole = |nodes: &BTreeMap<NodeId, TcpCluster>| {
        let leader = nodes[&A].leader();
        leader.is_some()
            && nodes.values().all(|system| {
                system.leader() == leader
                    && system.membership().self_status() == MemberStatus::Up
                    && system.membership().serving_members() == [A, B, C]
                    && system.cluster_voters() == [A, B, C]
            })
    };
    wait_until("the cluster to form", || whole(&nodes)).await;

    for node in [A, B, C] {
        let system = nodes.remove(&node).expect("the node");
        actor_runtime::stop(&system, async { 0 }).await;
        drop(system);
        let listener = rebind(peers[&node]).await;
        nodes.insert(node, voter(node, listener, &raft, &peers));
        let what = format!("the cluster to be whole after {node:?} restarts");
        wait_until(&what, || whole(&nodes)).await;
    }

    // The voters still commit.
    assert_eq!(nodes[&A].drain(C).await, Ok(()));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_restarted_voter_recovers_its_persisted_raft_state() {
    let data = tempfile::tempdir().unwrap();
    let raft = file_raft(data.path());

    let mut peers = BTreeMap::new();
    let mut listeners = Vec::new();
    for node in [A, B, C] {
        let (listener, addr) = bind().await;
        peers.insert(node, addr);
        listeners.push((node, listener));
    }
    let nodes: Vec<TcpCluster> = listeners
        .into_iter()
        .map(|(node, listener)| voter(node, listener, &raft, &peers))
        .collect();
    let (a, b, c) = (&nodes[0], &nodes[1], &nodes[2]);
    wait_until("one agreed leader", || {
        a.leader().is_some() && a.leader() == b.leader() && a.leader() == c.leader()
    })
    .await;

    // Commit a transition, and stop B once it has applied it.
    assert_eq!(a.drain(C).await, Ok(()));
    wait_until("B to see C draining", || {
        b.membership().status(C) == Some(MemberStatus::Draining)
    })
    .await;
    b.stop();
    sleep(Duration::from_millis(500)).await;

    // The term and the committed entry are on B's disk.
    let persisted = (raft.storage)(GroupId::CONTROL, B).load();
    assert!(persisted.term > 0);
    let drains_c = |entry: &actor_cluster::RaftEntry| {
        matches!(&entry.payload, EntryPayload::App(bytes)
            if MembershipCommand::decode(bytes) == Ok(MembershipCommand::Drain(C)))
    };
    assert!(persisted.log.iter().any(drains_c), "{:?}", persisted.log);

    // B comes back under the same id, directory, and port, with that state,
    // and its own proposal commits.
    let b = voter(B, rebind(peers[&B]).await, &raft, &peers);
    wait_until("the restarted B to see C draining", || {
        b.membership().status(C) == Some(MemberStatus::Draining)
    })
    .await;
    // A second try covers an election still settling, if B led before.
    assert!(b.resume(C).await.is_ok() || b.resume(C).await.is_ok());
    wait_until("every node to see C up", || {
        a.membership().status(C) == Some(MemberStatus::Up)
            && b.membership().status(C) == Some(MemberStatus::Up)
            && c.membership().self_status() == MemberStatus::Up
    })
    .await;
}
