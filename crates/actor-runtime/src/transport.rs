//! The TCP [`Transport`] (spec cluster §3.1, §4, §11).
//!
//! A node dials each peer and sends every frame for it over that one
//! connection, which keeps the frames in order. It only reads from the
//! connections it accepts: a reply comes back over the replier's own dial.
//!
//! Both ends open with a [`Hello`], over mutual TLS when configured, and drop
//! the connection on a mismatch. A node starts with the addresses in
//! [`TcpConfig::peers`] and learns more: each handshake gives a peer's
//! advertised address, and every [`GOSSIP_INTERVAL`] a node pushes the
//! addresses it knows to the peers it knows.
//!
//! A message on the stream is a `u32` big-endian length, then that many bytes:
//! JSON for the `Hello`, which precedes codec agreement, and the cluster's
//! codec for every [`Wire`] message after it.

use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::fmt::Display;
use std::io;
use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::MutexGuard;
use std::time::Duration;

use actor_cluster::Frame;
use actor_cluster::Transport;
use actor_cluster::TransportError;
use actor_cluster::WIRE;
use actor_core::NodeId;
use actor_serialization::Codec;
use actor_serialization::decode;
use actor_serialization::encode;
use serde::Deserialize;
use serde::Serialize;
use tokio::io::AsyncRead;
use tokio::io::AsyncReadExt;
use tokio::io::AsyncWrite;
use tokio::io::AsyncWriteExt;
use tokio::net::TcpListener;
use tokio::net::TcpStream;
use tokio::sync::mpsc;
use tokio::sync::watch;
use tokio::task::JoinSet;
use tokio::time::timeout;
use tokio_rustls::TlsAcceptor;
use tokio_rustls::TlsConnector;
use tokio_rustls::rustls;
use tokio_rustls::rustls::pki_types::CertificateDer;
use tokio_rustls::rustls::pki_types::PrivateKeyDer;
use tokio_rustls::rustls::pki_types::ServerName;

/// The longest message a node writes or reads. A longer length is refused
/// before anything is allocated for it (cluster §4).
const MAX_FRAME_LEN: u32 = 16 * 1024 * 1024;

/// The most a dial (connect and handshake) or an accepted handshake may take,
/// so a silent peer holds neither a sender nor a task.
const HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(5);

/// How often a node pushes the addresses it knows.
const GOSSIP_INTERVAL: Duration = Duration::from_secs(1);

/// The messages queued for one peer before a send fails: a slow peer costs
/// failed sends, not memory.
const OUTBOUND_CAPACITY: usize = 1024;

/// What a deployment chooses for its transport.
#[derive(Clone)]
pub struct TcpConfig {
    pub node: NodeId,
    /// Where peers dial this node. The listener's own address can be a wildcard.
    pub advertised: SocketAddr,
    /// The addresses known at start: enough to reach the cluster once.
    pub peers: BTreeMap<NodeId, SocketAddr>,
    /// Both ends must name the same codec (spec §3.4).
    pub codec: Arc<dyn Codec>,
    /// A peer that presents another secret is refused (cluster §11).
    pub cluster_secret: String,
    /// When set, the only nodes that may associate (cluster §11).
    pub allowlist: Option<BTreeSet<NodeId>>,
    pub encryption: Encryption,
}

/// How associations are protected. There is no default, so plaintext is always
/// a stated choice (cluster §11).
#[derive(Clone)]
pub enum Encryption {
    /// Both ends present a certificate, and the association is encrypted.
    MutualTls(TlsConfig),
    /// No encryption, for loopback or a network the operator controls. The
    /// cluster secret crosses the wire in the handshake, so whoever reads one
    /// handshake can join.
    PlaintextTrusted,
}

/// The certificates of a mutual-TLS association.
#[derive(Clone)]
pub struct TlsConfig {
    acceptor: TlsAcceptor,
    connector: TlsConnector,
    server_name: ServerName<'static>,
}

impl TlsConfig {
    /// Mutual TLS from one CA and this node's certificate and key. The CA
    /// verifies the peer in both directions, and `server_name` is the name
    /// every node's certificate is issued for.
    pub fn mutual(
        ca: CertificateDer<'static>,
        cert: CertificateDer<'static>,
        key: PrivateKeyDer<'static>,
        server_name: ServerName<'static>,
    ) -> Result<TlsConfig, rustls::Error> {
        let mut roots = rustls::RootCertStore::empty();
        roots.add(ca)?;
        let verifier = rustls::server::WebPkiClientVerifier::builder(Arc::new(roots.clone()))
            .build()
            .map_err(|err| rustls::Error::General(err.to_string()))?;
        let server = rustls::ServerConfig::builder()
            .with_client_cert_verifier(verifier)
            .with_single_cert(vec![cert.clone()], key.clone_key())?;
        let client = rustls::ClientConfig::builder()
            .with_root_certificates(roots)
            .with_client_auth_cert(vec![cert], key)?;
        Ok(TlsConfig {
            acceptor: TlsAcceptor::from(Arc::new(server)),
            connector: TlsConnector::from(Arc::new(client)),
            server_name,
        })
    }
}

/// The first message each end sends (cluster §4).
#[derive(Serialize, Deserialize)]
struct Hello {
    version: u16,
    node: NodeId,
    advertised: SocketAddr,
    codec_name: String,
    cluster_secret: String,
}

/// A message after the handshake: a frame for the cluster system, or an
/// address table the transport keeps to itself.
#[derive(Serialize, Deserialize)]
enum Wire {
    Frame(Frame),
    Endpoints(Vec<(NodeId, SocketAddr)>),
}

/// A connection, plain or TLS.
type Stream = Box<dyn Duplex>;
trait Duplex: AsyncRead + AsyncWrite + Unpin + Send {}
impl<T: AsyncRead + AsyncWrite + Unpin + Send> Duplex for T {}

/// The messages waiting to be written to one dialed peer. A closed queue is a
/// connection that ended.
type Queue = mpsc::Sender<Wire>;

struct Shared {
    config: TcpConfig,
    /// Frames for the cluster system, tagged with the node that sent them.
    inbound: async_channel::Sender<(NodeId, Frame)>,
    /// The connection this node dialed to each peer.
    dialed: Mutex<BTreeMap<NodeId, Queue>>,
    /// Where each other node is believed to listen.
    book: Mutex<BTreeMap<NodeId, SocketAddr>>,
    /// True once the transport has shut down.
    stopped: watch::Sender<bool>,
}

impl Shared {
    fn new(config: TcpConfig, inbound: async_channel::Sender<(NodeId, Frame)>) -> Shared {
        let shared = Shared {
            inbound,
            dialed: Mutex::default(),
            book: Mutex::default(),
            stopped: watch::Sender::new(false),
            config,
        };
        for (node, addr) in &shared.config.peers {
            shared.learn(*node, *addr);
        }
        shared
    }

    fn dialed(&self) -> MutexGuard<'_, BTreeMap<NodeId, Queue>> {
        self.dialed.lock().expect("the dialed mutex")
    }

    fn book(&self) -> MutexGuard<'_, BTreeMap<NodeId, SocketAddr>> {
        self.book.lock().expect("the book mutex")
    }

    /// Run `task` until it ends or the transport shuts down. Dropping the task
    /// closes whatever socket it holds.
    fn spawn(&self, task: impl Future<Output = ()> + Send + 'static) {
        let mut stopped = self.stopped.subscribe();
        tokio::spawn(async move {
            tokio::select! {
                () = task => {}
                () = async { let _ = stopped.wait_for(|stopped| *stopped).await; } => {}
            }
        });
    }

    /// Believe the latest claim about where `node` listens. This node's own
    /// address is not a peer's to change.
    fn learn(&self, node: NodeId, addr: SocketAddr) {
        if node != self.config.node {
            self.book().insert(node, addr);
        }
    }

    /// Every address this node knows, its own first.
    fn table(&self) -> Vec<(NodeId, SocketAddr)> {
        let mut table = vec![(self.config.node, self.config.advertised)];
        table.extend(self.book().iter().map(|(node, addr)| (*node, *addr)));
        table
    }

    /// The live connection to `peer`, if one is dialed.
    fn live(&self, peer: NodeId) -> Option<Queue> {
        self.dialed()
            .get(&peer)
            .filter(|queue| !queue.is_closed())
            .cloned()
    }

    /// Offer a freshly dialed connection. Two dials to one peer can finish
    /// together: the first keeps the peer, and the second gets the first's
    /// queue back and drops its own connection.
    fn admit(&self, peer: NodeId, candidate: &Queue) -> Option<Queue> {
        let mut dialed = self.dialed();
        if let Some(first) = dialed.get(&peer).filter(|queue| !queue.is_closed()) {
            return Some(first.clone());
        }
        dialed.insert(peer, candidate.clone());
        None
    }

    /// Forget `queue`, so the next send dials again. A successor that already
    /// took its place stays.
    fn evict(&self, peer: NodeId, queue: &Queue) {
        let mut dialed = self.dialed();
        if dialed.get(&peer).is_some_and(|now| now.same_channel(queue)) {
            dialed.remove(&peer);
        }
    }

    fn hello(&self) -> Hello {
        Hello {
            version: WIRE.version(),
            node: self.config.node,
            advertised: self.config.advertised,
            codec_name: self.config.codec.name().to_string(),
            cluster_secret: self.config.cluster_secret.clone(),
        }
    }

    /// Admit a peer's hello and learn its address, or say why not. The version
    /// is checked first, so a build skew never reads as a failed
    /// authentication (cluster §4). `dialed` is the node a dial meant to reach.
    fn meet(&self, hello: &Hello, dialed: Option<NodeId>) -> io::Result<()> {
        let config = &self.config;
        WIRE.admit(hello.version).map_err(invalid)?;
        if hello.codec_name != config.codec.name() {
            return Err(invalid(format!("codec mismatch: {}", hello.codec_name)));
        }
        if hello.cluster_secret != config.cluster_secret {
            return Err(invalid("cluster secret mismatch"));
        }
        if let Some(allowlist) = &config.allowlist
            && !allowlist.contains(&hello.node)
        {
            return Err(invalid(format!("node {} not in allowlist", hello.node)));
        }
        if let Some(dialed) = dialed
            && dialed != hello.node
        {
            return Err(invalid(format!("dialed {dialed}, reached {}", hello.node)));
        }
        self.learn(hello.node, hello.advertised);
        Ok(())
    }

    /// The connection to `peer`, dialed if none is live.
    async fn queue(&self, peer: NodeId) -> Result<Queue, TransportError> {
        if let Some(queue) = self.live(peer) {
            return Ok(queue);
        }
        let addr = self.book().get(&peer).copied();
        let dial = async {
            let addr = addr.ok_or_else(|| invalid("no known address"))?;
            let tcp = TcpStream::connect(addr).await?;
            let _ = tcp.set_nodelay(true);
            let mut stream: Stream = match &self.config.encryption {
                Encryption::MutualTls(tls) => {
                    Box::new(tls.connector.connect(tls.server_name.clone(), tcp).await?)
                }
                Encryption::PlaintextTrusted => Box::new(tcp),
            };
            write_hello(&mut stream, &self.hello()).await?;
            self.meet(&read_hello(&mut stream).await?, Some(peer))?;
            io::Result::Ok(stream)
        };
        let Ok(Ok(stream)) = timeout(HANDSHAKE_TIMEOUT, dial).await else {
            return Err(TransportError::Unreachable);
        };
        let (queue, messages) = mpsc::channel(OUTBOUND_CAPACITY);
        if let Some(first) = self.admit(peer, &queue) {
            return Ok(first);
        }
        self.spawn(write_messages(
            stream,
            messages,
            Arc::clone(&self.config.codec),
        ));
        Ok(queue)
    }
}

/// A TCP [`Transport`]. Clones share one set of connections.
#[derive(Clone)]
pub struct TcpTransport(Arc<Shared>);

impl TcpTransport {
    /// Serve `listener`, and return the transport with the inbound frames, both
    /// for `ClusterSystem::start`. Call it on a `tokio` runtime.
    pub fn start(
        config: TcpConfig,
        listener: TcpListener,
    ) -> (TcpTransport, async_channel::Receiver<(NodeId, Frame)>) {
        let (inbound, frames) = async_channel::unbounded();
        let shared = Arc::new(Shared::new(config, inbound));
        shared.spawn(accept(listener, Arc::clone(&shared)));
        shared.spawn(gossip(Arc::clone(&shared)));
        (TcpTransport(shared), frames)
    }
}

impl Transport for TcpTransport {
    async fn send(&self, peer: NodeId, frame: Frame) -> Result<(), TransportError> {
        let queue = self.0.queue(peer).await?;
        // A full queue or an ended connection fails this send, and the next one
        // dials again. Nothing is sent twice (spec §8.1).
        queue.try_send(Wire::Frame(frame)).map_err(|_| {
            self.0.evict(peer, &queue);
            TransportError::Unreachable
        })
    }

    fn shutdown(&self) {
        self.0.stopped.send_replace(true);
        self.0.inbound.close();
        self.0.dialed().clear();
    }
}

/// Accept connections until the listener fails.
async fn accept(listener: TcpListener, shared: Arc<Shared>) {
    while let Ok((tcp, _)) = listener.accept().await {
        let _ = tcp.set_nodelay(true);
        shared.spawn(read_messages(tcp, Arc::clone(&shared)));
    }
}

/// Serve one accepted connection: handshake, then read until it closes or
/// sends something malformed, which ends this association and nothing else
/// (cluster §4).
async fn read_messages(tcp: TcpStream, shared: Arc<Shared>) {
    let handshake = async {
        let mut stream: Stream = match &shared.config.encryption {
            Encryption::MutualTls(tls) => Box::new(tls.acceptor.accept(tcp).await?),
            Encryption::PlaintextTrusted => Box::new(tcp),
        };
        // The peer is checked before it is told anything.
        let hello = read_hello(&mut stream).await?;
        shared.meet(&hello, None)?;
        write_hello(&mut stream, &shared.hello()).await?;
        io::Result::Ok((stream, hello.node))
    };
    let Ok(Ok((mut stream, peer))) = timeout(HANDSHAKE_TIMEOUT, handshake).await else {
        return;
    };
    while let Ok(bytes) = read(&mut stream).await {
        match decode(shared.config.codec.as_ref(), &bytes) {
            Ok(Wire::Frame(frame)) => {
                if shared.inbound.send((peer, frame)).await.is_err() {
                    return;
                }
            }
            Ok(Wire::Endpoints(table)) => {
                for (node, addr) in table {
                    shared.learn(node, addr);
                }
            }
            Err(_) => return,
        }
    }
}

/// Write a dialed connection's queue until a write fails or the peer closes.
/// The peer never writes here after its hello, so any read ends the connection:
/// that is how a close is seen before the next write. Returning closes the
/// queue.
async fn write_messages(stream: Stream, mut messages: mpsc::Receiver<Wire>, codec: Arc<dyn Codec>) {
    let (mut reader, mut writer) = tokio::io::split(stream);
    let write_all = async {
        while let Some(message) = messages.recv().await {
            let Ok(bytes) = encode(codec.as_ref(), &message) else {
                return;
            };
            if write(&mut writer, &bytes).await.is_err() {
                return;
            }
        }
    };
    tokio::select! {
        () = write_all => {}
        _ = reader.read_u8() => {}
    }
}

/// Push the address table to every known peer, dialing where needed: this is
/// how a node seeded with one address reaches the rest.
async fn gossip(shared: Arc<Shared>) {
    loop {
        tokio::time::sleep(GOSSIP_INTERVAL).await;
        let table = shared.table();
        // Together, so an unreachable peer delays no other, and awaited, so
        // dials to it never pile up.
        let mut pushes = JoinSet::new();
        for &(peer, _) in &table[1..] {
            let (shared, table) = (Arc::clone(&shared), table.clone());
            pushes.spawn(async move {
                if let Ok(queue) = shared.queue(peer).await {
                    let _ = queue.try_send(Wire::Endpoints(table));
                }
            });
        }
        while pushes.join_next().await.is_some() {}
    }
}

async fn write_hello(stream: &mut Stream, hello: &Hello) -> io::Result<()> {
    write(stream, &serde_json::to_vec(hello).map_err(invalid)?).await
}

async fn read_hello(stream: &mut Stream) -> io::Result<Hello> {
    serde_json::from_slice(&read(stream).await?).map_err(invalid)
}

/// Write one length-prefixed message.
async fn write(stream: &mut (impl AsyncWrite + Unpin), bytes: &[u8]) -> io::Result<()> {
    let len = u32::try_from(bytes.len())
        .ok()
        .filter(|len| *len <= MAX_FRAME_LEN)
        .ok_or_else(|| invalid("message longer than the frame limit"))?;
    stream.write_all(&len.to_be_bytes()).await?;
    stream.write_all(bytes).await?;
    stream.flush().await
}

/// Read one length-prefixed message.
async fn read(stream: &mut (impl AsyncRead + Unpin)) -> io::Result<Vec<u8>> {
    let len = stream.read_u32().await?;
    if len > MAX_FRAME_LEN {
        return Err(invalid("message longer than the frame limit"));
    }
    let mut bytes = vec![0; len as usize];
    stream.read_exact(&mut bytes).await?;
    Ok(bytes)
}

fn invalid(why: impl Display) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, why.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;

    const ME: NodeId = NodeId::new(1);
    const B: NodeId = NodeId::new(2);
    const C: NodeId = NodeId::new(3);

    fn addr(port: u16) -> SocketAddr {
        SocketAddr::from(([127, 0, 0, 1], port))
    }

    /// A transport's state with no socket and no task behind it.
    fn shared() -> Shared {
        let config = TcpConfig {
            node: ME,
            advertised: addr(7401),
            peers: BTreeMap::from([(ME, addr(9999)), (B, addr(7402))]),
            codec: Arc::new(actor_serialization::JsonCodec),
            cluster_secret: "secret".to_string(),
            allowlist: None,
            encryption: Encryption::PlaintextTrusted,
        };
        Shared::new(config, async_channel::unbounded().0)
    }

    fn hello(version: u16) -> Hello {
        Hello {
            version,
            node: C,
            advertised: addr(7403),
            codec_name: "json".to_string(),
            cluster_secret: "secret".to_string(),
        }
    }

    #[test]
    fn a_peer_on_this_wire_version_associates_and_its_address_is_learned() {
        let shared = shared();
        shared.meet(&hello(WIRE.version()), None).expect("admitted");
        assert_eq!(shared.table().last(), Some(&(C, addr(7403))));
    }

    #[test]
    fn a_peer_on_another_wire_version_is_refused_by_name_before_its_secret_is_read() {
        let mut peer = hello(9);
        peer.cluster_secret = "wrong".to_string();
        let refusal = shared().meet(&peer, None).unwrap_err().to_string();
        assert!(
            refusal.contains("actor.wire") && refusal.contains("v9") && refusal.contains("v1"),
            "{refusal}"
        );
    }

    #[test]
    fn a_dial_that_reaches_another_node_is_refused() {
        assert!(shared().meet(&hello(WIRE.version()), Some(B)).is_err());
    }

    #[test]
    fn no_claim_moves_this_nodes_own_address_and_the_last_claim_about_a_peer_wins() {
        let shared = shared();
        shared.learn(ME, addr(8888));
        shared.learn(B, addr(7502));
        shared.learn(B, addr(7602));
        assert_eq!(shared.table(), vec![(ME, addr(7401)), (B, addr(7602))]);
    }

    #[test]
    fn the_first_of_two_dials_keeps_the_peer() {
        let shared = shared();
        let (first, _first_messages) = mpsc::channel(1);
        let (second, _second_messages) = mpsc::channel(1);
        assert!(shared.admit(B, &first).is_none());
        assert!(shared.admit(B, &second).expect("lost").same_channel(&first));
        assert!(shared.live(B).expect("live").same_channel(&first));
    }

    #[test]
    fn an_ended_connection_is_not_reused_and_evicting_it_spares_its_successor() {
        let shared = shared();
        let (ended, messages) = mpsc::channel(1);
        assert!(shared.admit(B, &ended).is_none());
        drop(messages);
        assert!(shared.live(B).is_none());

        let (successor, _messages) = mpsc::channel(1);
        assert!(shared.admit(B, &successor).is_none());
        shared.evict(B, &ended);
        assert!(shared.live(B).expect("live").same_channel(&successor));
        shared.evict(B, &successor);
        assert!(shared.live(B).is_none());
    }
}
