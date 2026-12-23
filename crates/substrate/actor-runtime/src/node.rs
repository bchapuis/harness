//! One node of a deployment, from start to stop: [`start`],
//! [`wait_for_cluster`], [`stop_signal`], and [`stop`].
//!
//! A deployment numbers its voters `1..=voters` and gives every process the
//! same port base: node `i` listens on `port_base + i - 1`. [`start`] derives the
//! dial map, the allowlist, and the Raft roster from that one plan, so the
//! three cannot disagree.

use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::net::SocketAddr;
use std::net::ToSocketAddrs;
use std::sync::Arc;
use std::time::Duration;

use actor::ActorSystem;
use actor::Clock;
use actor::EventSink;
use actor::NodeId;
use actor_cluster::ClusterConfig;
use actor_cluster::ClusterSystem;
use actor_cluster::MembershipMode;
use actor_serialization::Codec;
use tokio::net::TcpListener;

use crate::Encryption;
use crate::OsEntropy;
use crate::TcpCluster;
use crate::TcpConfig;
use crate::TcpTransport;
use crate::TokioClock;
use crate::TokioSpawner;

/// The most [`stop`] waits for the handoff, well inside the 120 s the
/// node's service unit allows a stop (`deploy/systemd/agent-node.service`).
const HANDOFF_TIMEOUT: Duration = Duration::from_secs(30);

/// The most [`stop`] waits, once the system is stopped, for the singleton
/// instances this node hosts to end (cluster-utilities §5 item 5). An
/// instance SHOULD stop promptly on its stop message (cluster-utilities §3.2
/// item 1), so this bounds only one that does not. With the handoff's 30 s it
/// stays inside the unit's 120 s.
const SINGLETON_TIMEOUT: Duration = Duration::from_secs(10);

/// What a deployment chooses for one node.
pub struct NodeConfig {
    /// This process's id: a voter inside `1..=voters`, a non-voting client
    /// outside it.
    pub node: NodeId,
    /// How many voters there are. Their ids are `1..=voters`, on every node
    /// alike.
    pub voters: u64,
    /// The host each voter is dialed at. Loopback when absent. A voter whose
    /// host does not resolve yet is looked up again until it does, so one that
    /// is gone does not keep another from restarting.
    pub peer_hosts: BTreeMap<NodeId, String>,
    /// The clients this node admits, by id and host. A client whose host does
    /// not resolve yet is admitted anyway, since it dials in.
    pub clients: BTreeMap<NodeId, String>,
    /// The interface to listen on: `0.0.0.0` in a container.
    pub bind_host: String,
    /// The host peers dial this node at, when it is not the default: a voter's
    /// `peer_hosts` entry, a client's `bind_host`.
    pub advertise_host: Option<String>,
    pub port_base: u16,
    /// What every node and client of the cluster presents (actor-cluster §10).
    /// Without one the node starts on a loopback `bind_host` only ([`listen`]),
    /// and an empty one is an error.
    pub cluster_secret: Option<String>,
    /// The one codec for the transport, the messages, and any store stamped
    /// with its name (entity-storage §3.2).
    pub codec: Codec,
    pub events: Arc<dyn EventSink>,
    pub encryption: Encryption,
    /// The membership mode, built from the voter roster `start` computed. A
    /// voter passes the roster to its `RaftConfig`.
    #[allow(clippy::type_complexity)]
    pub membership: Box<dyn FnOnce(&[NodeId]) -> MembershipMode>,
}

/// Start this process's node: listen, start the transport and the cluster
/// system over it, and add every admitted peer to the membership view.
pub async fn start(config: NodeConfig) -> Result<TcpCluster, String> {
    let node = config.node;
    let roster: Vec<NodeId> = (1..=config.voters).map(NodeId::new).collect();
    if let Some(id) = config.clients.keys().find(|id| roster.contains(id)) {
        return Err(format!(
            "client {id} is inside the voter roster 1..={}",
            config.voters
        ));
    }
    let addr = |host: &str, id: NodeId| node_addr(host, config.port_base, id);
    let peer_host = |id: &NodeId| {
        config
            .peer_hosts
            .get(id)
            .map_or("127.0.0.1", String::as_str)
    };

    let mut peers = BTreeMap::new();
    let mut unresolved = Vec::new();
    for id in roster.iter().copied().filter(|id| *id != node) {
        let (host, port) = (peer_host(&id), node_port(config.port_base, id)?);
        match resolve(host, port) {
            Ok(addr) => drop(peers.insert(id, addr)),
            Err(err) => {
                eprintln!("[{node}] voter {id} is not dialed yet: {err}; still looking");
                unresolved.push((id, host.to_string(), port));
            }
        }
    }
    let mut admitted: BTreeSet<NodeId> = roster.iter().copied().collect();
    for (&id, host) in &config.clients {
        admitted.insert(id);
        match addr(host, id) {
            Ok(addr) => drop(peers.insert(id, addr)),
            Err(err) => eprintln!("[{node}] client {id} admitted, though {err}: it dials in"),
        }
    }
    let advertise_addr = match &config.advertise_host {
        Some(host) => addr(host, node)?,
        None if roster.contains(&node) => addr(peer_host(&node), node)?,
        None => addr(&config.bind_host, node)?,
    };

    let port = node_port(config.port_base, node)?;
    let listener = listen(&config.bind_host, port, config.cluster_secret.as_deref())
        .await
        .map_err(|err| format!("transport: {err}"))?;
    let (transport, inbound) = TcpTransport::start(
        TcpConfig {
            node,
            advertise_addr,
            peers,
            codec: config.codec,
            cluster_secret: config.cluster_secret,
            allowlist: Some(admitted.clone()),
            encryption: config.encryption,
        },
        listener,
    );
    for (id, host, port) in unresolved {
        transport.resolve_later(id, host, port);
    }
    let system: TcpCluster = ClusterSystem::start(
        node,
        TokioClock,
        OsEntropy,
        TokioSpawner::current(),
        transport,
        inbound,
        ClusterConfig {
            codec: config.codec,
            events: config.events,
            membership: (config.membership)(&roster),
            // It need only differ from an earlier process's, and two processes
            // do not start in the same nanosecond, even after the clock was set
            // back. So the ids of an earlier one fail as `DeadLetter` here and
            // never reach whatever now holds their paths (actor §3.2).
            incarnation: TokioClock.now().as_nanos(),
            ..ClusterConfig::default()
        },
    );
    // A client is a member of the view, never of the Raft roster.
    for peer in admitted {
        if peer != node {
            system.add_member(peer);
        }
    }
    tokio::spawn(report_failure(system.clone()));
    Ok(system)
}

/// Listen on `host:port` for peers that must present `cluster_secret`. Without a
/// secret the address must be loopback, since whoever reaches the port is let in
/// (actor-cluster §10).
///
/// [`start`] opens the transport through this, and a node opens through it any
/// other port the secret guards. The address checked is the one bound, so a name
/// that resolves to several, or to another one later, opens nothing unchecked.
pub async fn listen(
    host: &str,
    port: u16,
    cluster_secret: Option<&str>,
) -> Result<TcpListener, String> {
    let addr = resolve(host, port)?;
    match cluster_secret {
        Some("") => {
            return Err(
                "the cluster secret is empty: set one, or give no --secret at all on loopback"
                    .to_string(),
            );
        }
        None if !addr.ip().is_loopback() => {
            return Err(format!(
                "{addr} is not loopback, and without a cluster secret whoever reaches it is let \
                 in: give every node and gateway the same --secret, or bind to loopback"
            ));
        }
        _ => {}
    }
    TcpListener::bind(addr)
        .await
        .map_err(|err| format!("bind {addr}: {err}"))
}

/// Print why this node stopped applying membership transitions, if it ever does
/// (actor-cluster §5.4.3 item 1): from outside it looks healthy, and a refused
/// format is the operator's to hear of (compatibility §3.3). Ends at the stop.
async fn report_failure(system: TcpCluster) {
    let node = system.node();
    tokio::select! {
        why = membership_failure(&system) => eprintln!("[{node}] {why}"),
        () = system.wait_stopped() => {}
    }
}

/// Resolve once the membership view reports a failure, with its reason.
async fn membership_failure(system: &TcpCluster) -> String {
    const POLL: Duration = Duration::from_secs(1);
    loop {
        if let Some(why) = system.membership().failure() {
            return why;
        }
        system.sleep(POLL).await;
    }
}

/// Node `id`'s transport address: `host`, a literal or a name to resolve, at
/// the node's port.
fn node_addr(host: &str, port_base: u16, id: NodeId) -> Result<SocketAddr, String> {
    resolve(host, node_port(port_base, id)?)
}

/// Node `id`'s port, `port_base + id - 1`. Ids come from an operator's flags, so
/// one with no port is an error.
fn node_port(port_base: u16, id: NodeId) -> Result<u16, String> {
    id.uid()
        .checked_sub(1)
        .and_then(|offset| u16::try_from(offset).ok())
        .and_then(|offset| port_base.checked_add(offset))
        .ok_or_else(|| format!("{id} has no port above base {port_base}"))
}

fn resolve(host: &str, port: u16) -> Result<SocketAddr, String> {
    (host, port)
        .to_socket_addrs()
        .map_err(|err| format!("{host}:{port} does not resolve: {err}"))?
        .next()
        .ok_or_else(|| format!("{host}:{port} does not resolve"))
}

/// Wait until the cluster can serve: every other voter of the roster `start`
/// gave this node is in its membership view, and the control group has a
/// leader. Past `budget` it reports what is missing and returns anyway,
/// because the layers above absorb a command issued too early.
pub async fn wait_for_cluster(system: &TcpCluster, budget: Duration) {
    const POLL: Duration = Duration::from_millis(100);
    let node = system.node();
    // By path: the trait's `node` and `sleep` would shadow the system's own.
    let mut peers = actor_cluster::RaftConsensus::configured_voters(system);
    peers.retain(|voter| *voter != node);
    let present = || {
        let view = system.membership().members();
        peers.iter().filter(|peer| view.contains(peer)).count()
    };
    // Counted polls on the system's clock, never a read of the host's.
    let polls = (budget.as_millis() / POLL.as_millis()).max(1) as u32;
    for poll in 0..polls {
        if present() == peers.len() && system.leader().is_some() {
            let waited = (POLL * poll).as_secs_f64();
            eprintln!("[{node}] cluster ready (leader elected) after {waited:.1}s");
            return;
        }
        system.sleep(POLL).await;
    }
    eprintln!(
        "[{node}] warning: cluster not ready after {:.0}s; serving anyway. \
         Voters in view {}/{}, leader {:?}",
        budget.as_secs_f64(),
        present(),
        peers.len(),
        system.leader(),
    );
}

/// Resolve on SIGTERM or SIGINT. Without a handler SIGTERM kills the process
/// before it can stop. Off Unix, only ctrl-c.
pub async fn stop_signal() {
    #[cfg(unix)]
    let terminate = async {
        use tokio::signal::unix::SignalKind;
        use tokio::signal::unix::signal;
        match signal(SignalKind::terminate()) {
            Ok(mut terminate) => drop(terminate.recv().await),
            Err(_) => std::future::pending().await,
        }
    };
    #[cfg(not(unix))]
    let terminate = std::future::pending::<()>();
    tokio::select! {
        _ = tokio::signal::ctrl_c() => {}
        () = terminate => {}
    }
}

/// Stop this node: run `handoff`, stop the system, and wait for the singleton
/// instances it hosts to end.
///
/// The node stays a member, and a voter if it was one, so the next process
/// under its id takes its place back; until then its peers see it unreachable.
/// It does not leave (actor-cluster §5.3): a leave is final, and an id that left
/// never rejoins. [`ClusterSystem::leave`] is for a node that is not coming
/// back.
///
/// `handoff` hands this node's shard leaderships to other replicas and
/// resolves to how many it kept. It runs first, while the node is still a full
/// member, and is cut off after 30 seconds.
pub async fn stop(system: &TcpCluster, handoff: impl Future<Output = usize>) {
    let node = system.node();
    eprintln!("[{node}] stop signal received; handing off shard leadership");
    match tokio::time::timeout(HANDOFF_TIMEOUT, handoff).await {
        Ok(0) => eprintln!("[{node}] handed off every led shard; stopping"),
        Ok(kept) => {
            eprintln!("[{node}] {kept} shard(s) kept their leader (no caught-up replica); stopping")
        }
        Err(_) => eprintln!("[{node}] handoff still running after {HANDOFF_TIMEOUT:?}; stopping"),
    }
    system.stop();
    if tokio::time::timeout(SINGLETON_TIMEOUT, system.wait_stopped())
        .await
        .is_err()
    {
        eprintln!(
            "[{node}] a singleton instance still running after {SINGLETON_TIMEOUT:?}; stopping anyway"
        );
    }
}

#[cfg(test)]
mod tests {
    use actor_cluster::DowningPolicy;
    use actor_cluster::GroupId;
    use actor_cluster::LeaderMode;
    use actor_cluster::RaftConfig;
    use actor_cluster::RaftConsensus;
    use actor_cluster::SwimConfig;

    use super::*;

    const ME: NodeId = NodeId::new(1);

    /// Node 1 of `voters`, in leader mode, on a free port of the loopback.
    async fn start_one(voters: u64, peer_hosts: &[(u64, &str)]) -> Result<TcpCluster, String> {
        start_on("127.0.0.1", Some("test"), voters, peer_hosts).await
    }

    async fn start_on(
        bind_host: &str,
        secret: Option<&str>,
        voters: u64,
        peer_hosts: &[(u64, &str)],
    ) -> Result<TcpCluster, String> {
        let free = TcpListener::bind("127.0.0.1:0").await.expect("a port");
        let port_base = free.local_addr().expect("an address").port();
        drop(free);
        start(NodeConfig {
            node: ME,
            voters,
            peer_hosts: peer_hosts
                .iter()
                .map(|&(id, host)| (NodeId::new(id), host.to_string()))
                .collect(),
            clients: BTreeMap::new(),
            bind_host: bind_host.to_string(),
            advertise_host: None,
            port_base,
            cluster_secret: secret.map(str::to_string),
            codec: Codec::Json,
            events: Arc::new(()),
            encryption: Encryption::PlaintextTrusted,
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

    /// No resolver takes a name with a space in it, so none is asked.
    const NOWHERE: &str = "no such host";

    #[tokio::test]
    async fn a_peer_whose_host_does_not_resolve_does_not_keep_a_voter_from_starting() {
        let system = start_one(3, &[(2, NOWHERE)]).await.expect("started");
        let voters = [ME, NodeId::new(2), NodeId::new(3)];
        assert_eq!(system.configured_voters(), voters);
        assert_eq!(system.membership().members(), voters[1..]);
        system.stop();
        // Its own address is what the others dial.
        assert!(start_one(1, &[(1, NOWHERE)]).await.is_err());
    }

    #[tokio::test]
    async fn a_node_without_a_secret_starts_on_loopback_only() {
        for (host, secret) in [("127.0.0.1", None), ("0.0.0.0", Some("s3cret"))] {
            let system = start_on(host, secret, 1, &[]).await.expect(host);
            system.stop();
        }
        // This node advertises loopback: the address it listens on decides.
        let refused = start_on("0.0.0.0", None, 1, &[]).await;
        let why = refused.err().expect("refused");
        assert!(why.contains("0.0.0.0") && why.contains("--secret"), "{why}");
    }

    #[tokio::test]
    async fn only_a_loopback_address_is_listened_on_without_a_secret() {
        let why = |host: &'static str, secret| async move {
            listen(host, 0, secret).await.err().unwrap_or_default()
        };
        // Not every host has the last two, so binding them can fail.
        for host in ["127.0.0.1", "localhost", "127.8.8.8", "::1"] {
            assert!(!why(host, None).await.contains("not loopback"), "{host}");
            assert!(why(host, Some("")).await.contains("empty"), "{host}");
        }
        for host in ["0.0.0.0", "::", "10.0.0.1", "::ffff:10.0.0.1"] {
            assert!(why(host, None).await.contains("not loopback"), "{host}");
            assert!(why(host, Some("")).await.contains("empty"), "{host}");
        }
    }

    /// A transition from another build stops this node's view, and the reason
    /// it reports keeps the refusal's wording.
    #[tokio::test]
    async fn a_refused_transition_is_reported_with_its_wording() {
        let system = start_one(1, &[]).await.expect("started");
        let mut later = b"ACMEMB".to_vec();
        later.extend_from_slice(&9u16.to_le_bytes());
        let reported = tokio::time::timeout(Duration::from_secs(20), async {
            while !system.group_is_leader(GroupId::CONTROL) {
                system.sleep(Duration::from_millis(20)).await;
            }
            system.propose_to(GroupId::CONTROL, later).await;
            membership_failure(&system).await
        });
        let why = reported.await.expect("reported");
        assert!(
            why.contains("actor.membership: found v9, this build reads v1"),
            "{why}"
        );
        system.stop();
    }

    #[test]
    fn node_one_listens_on_the_base_and_each_next_id_one_port_higher() {
        for (id, port) in [(1, 7401), (2, 7402), (9, 7409)] {
            let addr = node_addr("127.0.0.1", 7401, NodeId::new(id)).expect("an address");
            assert_eq!(addr.to_string(), format!("127.0.0.1:{port}"));
        }
    }

    #[test]
    fn an_id_with_no_port_is_an_error() {
        for (base, id) in [(7401, 0), (7401, 1 << 20), (u16::MAX, 2)] {
            assert!(node_addr("127.0.0.1", base, NodeId::new(id)).is_err());
        }
    }
}
