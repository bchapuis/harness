//! The TCP [`Transport`] (actor-cluster §3.1, §4, §10).
//!
//! Each known peer has one task, its link: it dials the peer, writes every frame
//! for it over that one connection, which keeps the frames in order, and dials
//! again when the connection ends. A send only queues a frame for the link, so
//! a dead peer never holds a sender. A node reads frames only from the
//! connections it accepts: a reply comes back over the replier's own link.
//!
//! Both ends open with a [`Hello`], over mutual TLS when configured. The end that
//! refuses the other says why before it closes, so both report the refusal. A
//! node starts with the addresses in [`TcpConfig::peers`] and learns more: each
//! handshake gives a peer's advertised address, and every [`GOSSIP_INTERVAL`] a
//! link pushes the addresses this node knows.
//!
//! The accepting end writes one byte every [`GOSSIP_INTERVAL`]. A host that died
//! closes nothing, and writes to it succeed until its socket's buffer fills: the
//! missing byte is how the dialer learns.
//!
//! A message on the stream is a `u32` big-endian length, then that many bytes:
//! JSON for the handshake, which precedes codec agreement, and the cluster's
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

use actor::NodeId;
use actor_cluster::Frame;
use actor_cluster::Transport;
use actor_cluster::TransportError;
use actor_cluster::WIRE;
use actor_serialization::Codec;
use serde::Deserialize;
use serde::Serialize;
use tokio::io::AsyncRead;
use tokio::io::AsyncReadExt;
use tokio::io::AsyncWrite;
use tokio::io::AsyncWriteExt;
use tokio::net::TcpListener;
use tokio::net::TcpStream;
use tokio::sync::Notify;
use tokio::sync::OwnedSemaphorePermit;
use tokio::sync::Semaphore;
use tokio::sync::mpsc;
use tokio::sync::watch;
use tokio::time::Instant;
use tokio::time::timeout;
use tokio_rustls::TlsAcceptor;
use tokio_rustls::TlsConnector;
use tokio_rustls::rustls;
use tokio_rustls::rustls::pki_types::CertificateDer;
use tokio_rustls::rustls::pki_types::PrivateKeyDer;
use tokio_rustls::rustls::pki_types::ServerName;

/// The longest message a node writes or reads. A longer length is refused
/// before anything is allocated for it (actor-cluster §4).
const MAX_FRAME_BYTES: u32 = 16 * 1024 * 1024;

/// The longest handshake message, which an unauthenticated peer can send.
const MAX_HELLO_BYTES: u32 = 16 * 1024;

/// The most a dial (connect and handshake) or an accepted handshake may take,
/// so a silent peer holds no task.
const HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(5);

/// The accepted connections whose handshake may be unfinished at once. Anyone who
/// can reach the port can open one, so past this many the rest wait in the
/// listener's backlog, holding no descriptor and no task (actor-cluster §10).
const MAX_HANDSHAKES: usize = 64;

/// The pause between two lookups of a peer whose name does not resolve.
const RESOLVE_RETRY: Duration = Duration::from_secs(1);

/// How often a link pushes the addresses this node knows, and the accepting end
/// of a connection shows it is alive.
const GOSSIP_INTERVAL: Duration = Duration::from_secs(1);

/// How long an accepting end may be silent before the dialer gives it up.
const SILENCE_TIMEOUT: Duration = Duration::from_secs(10);

/// The pause after a link's first failure, doubled up to the last at each
/// further one.
const FIRST_RETRY: Duration = Duration::from_millis(50);
const LAST_RETRY: Duration = Duration::from_secs(1);

/// The pause after a failed accept, such as one that found no free descriptor.
const ACCEPT_RETRY: Duration = Duration::from_millis(100);

/// How long the same report is held back after it was printed.
const REPORT_INTERVAL: Duration = Duration::from_secs(60);

/// The reports held back at once. A peer chooses part of a report's text, so
/// past this many new ones are dropped.
const MAX_REPORTS: usize = 64;

/// The messages queued for one peer before a send fails: a slow peer costs
/// failed sends, not memory.
const OUTBOUND_CAPACITY: usize = 1024;

/// What a deployment chooses for its transport.
#[derive(Clone)]
pub struct TcpConfig {
    pub node: NodeId,
    /// Where peers dial this node. The listener's own address can be a wildcard.
    pub advertise_addr: SocketAddr,
    /// The addresses known at start: enough to reach the cluster once.
    pub peers: BTreeMap<NodeId, SocketAddr>,
    /// Both ends must name the same codec (actor §3.4).
    pub codec: Codec,
    /// A peer that presents another is refused, and none matches only none
    /// (actor-cluster §10). [`crate::listen`] keeps a node with none on loopback.
    pub cluster_secret: Option<String>,
    /// When set, the only nodes that may associate (actor-cluster §10).
    pub allowlist: Option<BTreeSet<NodeId>>,
    pub encryption: Encryption,
}

/// How associations are protected. There is no default, so plaintext is always
/// a stated choice (actor-cluster §10).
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

/// The first message each end sends (actor-cluster §4). Its `version` is read on
/// its own, before the rest: another version may hold other fields.
#[derive(Serialize, Deserialize)]
struct Hello {
    version: u16,
    node: NodeId,
    advertise_addr: SocketAddr,
    codec_name: String,
    /// Empty when the sender has none.
    cluster_secret: String,
}

/// What an accepting end answers in place of its hello when it refuses the
/// dialer. It holds nothing a stranger may not see: no secret, and no address.
#[derive(Serialize, Deserialize)]
struct Refusal {
    version: u16,
    refused: String,
}

/// The one field every version of a handshake message has.
#[derive(Deserialize)]
struct Versioned {
    version: u16,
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

/// One known peer, and the sending end of its link.
struct Peer {
    addr: SocketAddr,
    /// Whether the peer gave `addr` itself. Another node's word for it can be
    /// old, and replaces it only once a dial there has failed.
    first_hand: bool,
    /// False from a failed dial until one succeeds: sends fail at once.
    reachable: bool,
    queue: mpsc::Sender<Frame>,
    /// Told when the peer shows itself alive, which is worth a dial now, or
    /// gives another address, which ends the connection to the old one.
    heard: Arc<Notify>,
}

struct Shared {
    config: TcpConfig,
    /// Frames for the cluster system, tagged with the node that sent them.
    inbound: async_channel::Sender<(NodeId, Frame)>,
    /// Every other node this one knows, each with a running link.
    peers: Mutex<BTreeMap<NodeId, Peer>>,
    /// When each report was last printed.
    reports: Mutex<BTreeMap<String, Instant>>,
    /// One permit for each accepted connection still in its handshake.
    handshakes: Arc<Semaphore>,
    /// True once the transport has shut down.
    stopped: watch::Sender<bool>,
}

impl Shared {
    fn new(config: TcpConfig, inbound: async_channel::Sender<(NodeId, Frame)>) -> Arc<Shared> {
        let shared = Arc::new(Shared {
            inbound,
            peers: Mutex::default(),
            reports: Mutex::default(),
            handshakes: Arc::new(Semaphore::new(MAX_HANDSHAKES)),
            stopped: watch::Sender::new(false),
            config,
        });
        for (node, addr) in &shared.config.peers {
            shared.learn(*node, *addr, false);
        }
        shared
    }

    fn peers(&self) -> MutexGuard<'_, BTreeMap<NodeId, Peer>> {
        self.peers.lock().expect("the peers mutex")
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

    /// Print a report, unless the same one was printed within
    /// [`REPORT_INTERVAL`]. Returns whether it was printed.
    fn report(&self, report: String) -> bool {
        let now = Instant::now();
        let mut reports = self.reports.lock().expect("the reports mutex");
        reports.retain(|_, printed| now.duration_since(*printed) < REPORT_INTERVAL);
        if reports.contains_key(&report) || reports.len() >= MAX_REPORTS {
            return false;
        }
        eprintln!("[{}] {report}", self.config.node);
        reports.insert(report, now);
        true
    }

    /// Take a claim about where `node` listens, `first_hand` when it is the
    /// node's own, and start a link to a node not known before. This node's own
    /// address is not a peer's to change.
    fn learn(self: &Arc<Self>, node: NodeId, addr: SocketAddr, first_hand: bool) {
        if node == self.config.node {
            return;
        }
        let mut peers = self.peers();
        if let Some(peer) = peers.get_mut(&node) {
            if first_hand || !peer.first_hand {
                peer.addr = addr;
                peer.first_hand = first_hand;
            }
            return;
        }
        let (queue, frames) = mpsc::channel(OUTBOUND_CAPACITY);
        let heard = Arc::new(Notify::new());
        peers.insert(
            node,
            Peer {
                addr,
                first_hand,
                reachable: true,
                queue,
                heard: Arc::clone(&heard),
            },
        );
        self.spawn(link(Arc::clone(self), node, frames, heard));
    }

    /// Every address this node knows, its own first.
    fn table(&self) -> Vec<(NodeId, SocketAddr)> {
        let mut table = vec![(self.config.node, self.config.advertise_addr)];
        table.extend(self.peers().iter().map(|(node, peer)| (*node, peer.addr)));
        table
    }

    /// Where `peer` listens. A link's peer is always known until the stop.
    fn addr(&self, peer: NodeId) -> Option<SocketAddr> {
        self.peers().get(&peer).map(|peer| peer.addr)
    }

    fn reached(&self, peer: NodeId) {
        if let Some(peer) = self.peers().get_mut(&peer) {
            peer.reachable = true;
        }
    }

    /// Fail sends to `peer` from here on, and drop what waits for it: its
    /// senders have moved on by the time it answers.
    fn unreached(&self, peer: NodeId, frames: &mut mpsc::Receiver<Frame>) {
        let mut peers = self.peers();
        if let Some(peer) = peers.get_mut(&peer) {
            peer.reachable = false;
            peer.first_hand = false;
        }
        while frames.try_recv().is_ok() {}
    }

    fn hello(&self) -> Hello {
        Hello {
            version: WIRE.version(),
            node: self.config.node,
            advertise_addr: self.config.advertise_addr,
            codec_name: self.config.codec.name().to_string(),
            cluster_secret: self.config.cluster_secret.clone().unwrap_or_default(),
        }
    }

    /// Admit a peer's hello and learn its address, or say why not. The version
    /// was admitted before the hello was decoded. `dialed` is the node a dial
    /// meant to reach.
    fn meet(self: &Arc<Self>, hello: &Hello, dialed: Option<NodeId>) -> io::Result<()> {
        let config = &self.config;
        if hello.codec_name != config.codec.name() {
            return Err(invalid(format!(
                "codec mismatch: found {:?}, this node speaks {:?}",
                hello.codec_name,
                config.codec.name()
            )));
        }
        if hello.cluster_secret != config.cluster_secret.as_deref().unwrap_or_default() {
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
        self.learn(hello.node, hello.advertise_addr, true);
        // Only a peer that dialed: a link that woke itself would never pause.
        if dialed.is_none()
            && let Some(peer) = self.peers().get(&hello.node)
        {
            peer.heard.notify_one();
        }
        Ok(())
    }

    /// Dial `peer` and complete the handshake. Returns the connection and the
    /// address the peer advertised on it.
    async fn dial(self: &Arc<Self>, peer: NodeId) -> io::Result<(Stream, SocketAddr)> {
        let addr = self.addr(peer).ok_or(io::ErrorKind::NotFound)?;
        let tcp = TcpStream::connect(addr).await?;
        let _ = tcp.set_nodelay(true);
        let mut stream: Stream = match &self.config.encryption {
            Encryption::MutualTls(tls) => {
                Box::new(tls.connector.connect(tls.server_name.clone(), tcp).await?)
            }
            Encryption::PlaintextTrusted => Box::new(tcp),
        };
        write_json(&mut stream, &self.hello()).await?;
        let hello = read_hello(&mut stream).await?;
        self.meet(&hello, Some(peer))?;
        Ok((stream, hello.advertise_addr))
    }

    /// The accepting end's handshake. Returns the connection and its peer.
    async fn admit(self: &Arc<Self>, tcp: TcpStream) -> io::Result<(Stream, NodeId)> {
        let mut stream: Stream = match &self.config.encryption {
            Encryption::MutualTls(tls) => Box::new(tls.acceptor.accept(tcp).await?),
            Encryption::PlaintextTrusted => Box::new(tcp),
        };
        // The peer is checked before it is told anything but why it is refused.
        let met = match read_hello(&mut stream).await {
            Ok(hello) => self.meet(&hello, None).map(|()| hello.node),
            Err(err) => Err(err),
        };
        match met {
            Ok(peer) => {
                write_json(&mut stream, &self.hello()).await?;
                Ok((stream, peer))
            }
            Err(err) => {
                if is_refusal(&err) {
                    let refusal = Refusal {
                        version: WIRE.version(),
                        refused: err.to_string(),
                    };
                    let _ = write_json(&mut stream, &refusal).await;
                }
                Err(err)
            }
        }
    }
}

/// Keep one peer connected, and write it the frames queued for it, until the
/// transport stops.
async fn link(
    shared: Arc<Shared>,
    peer: NodeId,
    mut frames: mpsc::Receiver<Frame>,
    heard: Arc<Notify>,
) {
    let mut pause = FIRST_RETRY;
    loop {
        match timeout(HANDSHAKE_TIMEOUT, shared.dial(peer)).await {
            Ok(Ok((stream, advertised))) => {
                shared.reached(peer);
                let connected = Instant::now();
                tokio::select! {
                    () = write_frames(stream, &mut frames, &shared) => {}
                    () = moved(&shared, peer, advertised, &heard) => {}
                }
                // One that lasted is dialed again at once.
                if connected.elapsed() >= LAST_RETRY {
                    pause = FIRST_RETRY;
                    continue;
                }
            }
            failed => {
                // A dead peer is the detector's to report, a refusal no one else's.
                if let Ok(Err(err)) = &failed
                    && is_refusal(err)
                {
                    shared.report(format!("cannot associate with node {peer}: {err}"));
                }
                shared.unreached(peer, &mut frames);
            }
        }
        tokio::select! {
            () = tokio::time::sleep(pause) => {}
            () = heard.notified() => {}
        }
        pause = LAST_RETRY.min(pause * 2);
    }
}

/// Resolve once `peer` itself says it listens elsewhere than `advertised`: the
/// process at the other end of the old connection is gone.
async fn moved(shared: &Shared, peer: NodeId, advertised: SocketAddr, heard: &Notify) {
    while shared.addr(peer) == Some(advertised) {
        heard.notified().await;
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
        let shared = Shared::new(config, inbound);
        shared.spawn(accept(listener, Arc::clone(&shared)));
        (TcpTransport(shared), frames)
    }

    /// Look `host` up until it resolves, and take it as where `peer` listens,
    /// unless `peer` has said so itself by then.
    pub(crate) fn resolve_later(&self, peer: NodeId, host: String, port: u16) {
        let lookup = move || {
            let host = host.clone();
            async move {
                let found = tokio::net::lookup_host((host, port)).await;
                found.ok().and_then(|mut addrs| addrs.next())
            }
        };
        self.0
            .spawn(learn_once_found(Arc::clone(&self.0), peer, lookup));
    }
}

async fn learn_once_found<L>(shared: Arc<Shared>, peer: NodeId, lookup: impl Fn() -> L)
where
    L: Future<Output = Option<SocketAddr>>,
{
    loop {
        tokio::time::sleep(RESOLVE_RETRY).await;
        if let Some(addr) = lookup().await {
            shared.learn(peer, addr, false);
            return;
        }
    }
}

impl Transport for TcpTransport {
    /// Queue `frame` for the peer's link. A peer whose last dial failed, or whose
    /// queue is full, fails the send at once (actor-cluster §3.1).
    async fn send(&self, peer: NodeId, frame: Frame) -> Result<(), TransportError> {
        self.0
            .peers()
            .get(&peer)
            .filter(|peer| peer.reachable)
            .and_then(|peer| peer.queue.try_send(frame).ok())
            .ok_or(TransportError::Unreachable)
    }

    fn stop(&self) {
        self.0.stopped.send_replace(true);
        self.0.inbound.close();
        self.0.peers().clear();
    }
}

/// Where connections come from: a [`TcpListener`], or a test's.
trait Listen: Send + 'static {
    fn accept(&self) -> impl Future<Output = io::Result<TcpStream>> + Send;
}

impl Listen for TcpListener {
    async fn accept(&self) -> io::Result<TcpStream> {
        Ok(TcpListener::accept(self).await?.0)
    }
}

/// Accept connections until the transport stops. An error is one connection's,
/// or a shortage that passes, so it never ends the loop.
async fn accept(listener: impl Listen, shared: Arc<Shared>) {
    loop {
        let permit = Arc::clone(&shared.handshakes).acquire_owned().await;
        let handshake = permit.expect("the semaphore is never closed");
        match listener.accept().await {
            Ok(tcp) => {
                let _ = tcp.set_nodelay(true);
                shared.spawn(serve(tcp, handshake, Arc::clone(&shared)));
            }
            Err(err) => {
                shared.report(format!("cannot accept a connection: {err}; retrying"));
                tokio::time::sleep(ACCEPT_RETRY).await;
            }
        }
    }
}

/// Serve one accepted connection: handshake, then read until it closes or
/// sends something malformed, which ends this association and nothing else
/// (actor-cluster §4). `handshake` is given back once the peer is admitted or
/// refused.
async fn serve(tcp: TcpStream, handshake: OwnedSemaphorePermit, shared: Arc<Shared>) {
    let from = tcp.peer_addr().map(|addr| addr.ip());
    let (stream, peer) = match timeout(HANDSHAKE_TIMEOUT, shared.admit(tcp)).await {
        Ok(Ok(admitted)) => admitted,
        Ok(Err(err)) => {
            if let Ok(ip) = from
                && is_refusal(&err)
            {
                shared.report(format!("refused a peer at {ip}: {err}"));
            }
            return;
        }
        Err(_) => return,
    };
    drop(handshake);
    let (mut reader, mut writer) = tokio::io::split(stream);
    tokio::select! {
        () = read_messages(&mut reader, peer, &shared) => {}
        () = show_alive(&mut writer) => {}
    }
}

async fn read_messages(reader: &mut (impl AsyncRead + Unpin), peer: NodeId, shared: &Arc<Shared>) {
    while let Ok(bytes) = read(reader, MAX_FRAME_BYTES).await {
        match shared.config.codec.decode(&bytes) {
            Ok(Wire::Frame(frame)) => {
                if shared.inbound.send((peer, frame)).await.is_err() {
                    return;
                }
            }
            Ok(Wire::Endpoints(table)) => {
                for (node, addr) in table {
                    shared.learn(node, addr, false);
                }
            }
            Err(_) => return,
        }
    }
}

/// Write one byte every [`GOSSIP_INTERVAL`], until a write fails.
async fn show_alive(writer: &mut (impl AsyncWrite + Unpin)) {
    loop {
        tokio::time::sleep(GOSSIP_INTERVAL).await;
        if writer.write_all(&[0]).await.is_err() || writer.flush().await.is_err() {
            return;
        }
    }
}

/// Write a dialed connection's frames, and the address table every
/// [`GOSSIP_INTERVAL`], which is how a node seeded with one address reaches the
/// rest. Ends when a write fails, or the peer closes or falls silent.
async fn write_frames(stream: Stream, frames: &mut mpsc::Receiver<Frame>, shared: &Shared) {
    let (mut reader, mut writer) = tokio::io::split(stream);
    let write_all = async {
        let mut gossip = tokio::time::interval(GOSSIP_INTERVAL);
        loop {
            let message = tokio::select! {
                frame = frames.recv() => match frame {
                    Some(frame) => Wire::Frame(frame),
                    None => return,
                },
                _ = gossip.tick() => Wire::Endpoints(shared.table()),
            };
            let Ok(bytes) = shared.config.codec.encode(&message) else {
                return;
            };
            if write(&mut writer, &bytes).await.is_err() {
                return;
            }
        }
    };
    let watch = async { while let Ok(Ok(_)) = timeout(SILENCE_TIMEOUT, reader.read_u8()).await {} };
    tokio::select! {
        () = write_all => {}
        () = watch => {}
    }
}

async fn write_json(stream: &mut Stream, message: &impl Serialize) -> io::Result<()> {
    write(stream, &serde_json::to_vec(message).map_err(invalid)?).await
}

/// Read the other end's hello. The version is read and checked alone first, so a
/// build skew is refused by name, and never reads as a malformed hello or a
/// failed authentication (actor-cluster §4).
async fn read_hello(stream: &mut Stream) -> io::Result<Hello> {
    let bytes = read(stream, MAX_HELLO_BYTES).await?;
    let Versioned { version } = serde_json::from_slice(&bytes).map_err(invalid)?;
    WIRE.admit(version).map_err(invalid)?;
    if let Ok(Refusal { refused, .. }) = serde_json::from_slice(&bytes) {
        return Err(invalid(format!("the peer refused: {refused:?}")));
    }
    serde_json::from_slice(&bytes).map_err(invalid)
}

/// Whether a handshake failed on what the peer is or said, and not on reaching
/// it. TLS reports a certificate it refuses the same way.
fn is_refusal(err: &io::Error) -> bool {
    err.kind() == io::ErrorKind::InvalidData
}

/// Write one length-prefixed message.
async fn write(stream: &mut (impl AsyncWrite + Unpin), bytes: &[u8]) -> io::Result<()> {
    let len = u32::try_from(bytes.len())
        .ok()
        .filter(|len| *len <= MAX_FRAME_BYTES)
        .ok_or_else(|| invalid("message longer than the frame limit"))?;
    stream.write_all(&len.to_be_bytes()).await?;
    stream.write_all(bytes).await?;
    stream.flush().await
}

/// Read one length-prefixed message of at most `limit` bytes.
async fn read(stream: &mut (impl AsyncRead + Unpin), limit: u32) -> io::Result<Vec<u8>> {
    let len = stream.read_u32().await?;
    if len > limit {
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
    use std::sync::atomic::AtomicBool;
    use std::sync::atomic::Ordering;

    use super::*;

    const ME: NodeId = NodeId::new(1);
    const B: NodeId = NodeId::new(2);
    const C: NodeId = NodeId::new(3);

    fn addr(port: u16) -> SocketAddr {
        SocketAddr::from(([127, 0, 0, 1], port))
    }

    fn config(node: NodeId, peers: &[(NodeId, SocketAddr)]) -> TcpConfig {
        TcpConfig {
            node,
            advertise_addr: addr(7401),
            peers: peers.iter().copied().collect(),
            codec: actor_serialization::Codec::Json,
            cluster_secret: Some("secret".to_string()),
            allowlist: None,
            encryption: Encryption::PlaintextTrusted,
        }
    }

    /// This node's state, knowing `peers`, with no listener.
    fn shared(peers: &[(NodeId, SocketAddr)]) -> Arc<Shared> {
        Shared::new(config(ME, peers), async_channel::unbounded().0)
    }

    async fn listen() -> (TcpListener, SocketAddr) {
        let listener = TcpListener::bind(addr(0)).await.unwrap();
        let addr = listener.local_addr().unwrap();
        (listener, addr)
    }

    fn hello(node: NodeId, advertise_addr: SocketAddr) -> Hello {
        Hello {
            version: WIRE.version(),
            node,
            advertise_addr,
            codec_name: "json".to_string(),
            cluster_secret: "secret".to_string(),
        }
    }

    fn frame(seq: u64) -> Frame {
        Frame::Ping {
            seq,
            incarnation: 0,
            digest: Vec::new(),
        }
    }

    async fn soon<T>(what: &str, reached: impl Future<Output = T>) -> T {
        timeout(Duration::from_secs(5), reached)
            .await
            .unwrap_or_else(|_| panic!("timed out: {what}"))
    }

    async fn wait_until(what: &str, mut reached: impl FnMut() -> bool) {
        soon(what, async {
            while !reached() {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await;
    }

    fn reports(shared: &Shared) -> Vec<String> {
        shared.reports.lock().unwrap().keys().cloned().collect()
    }

    /// Take the next connection as node B, which advertises `at`.
    async fn accept_as_b(listener: &TcpListener, at: SocketAddr) -> Stream {
        soon("a dial", async {
            let mut stream: Stream = Box::new(TcpListener::accept(listener).await.unwrap().0);
            read_hello(&mut stream).await.unwrap();
            write_json(&mut stream, &hello(B, at)).await.unwrap();
            stream
        })
        .await
    }

    /// The next frame's sequence number, past the address tables.
    async fn next_seq(stream: &mut Stream) -> u64 {
        soon("a frame", async {
            loop {
                let bytes = read(stream, MAX_FRAME_BYTES).await.expect("a message");
                let codec = actor_serialization::Codec::Json;
                if let Wire::Frame(Frame::Ping { seq, .. }) = codec.decode(&bytes).unwrap() {
                    return seq;
                }
            }
        })
        .await
    }

    // --- Sending ---

    /// The listener's backlog takes the connection and nothing ever answers it:
    /// to a dialer, a host that swallows packets.
    #[tokio::test]
    async fn a_send_to_a_peer_that_never_answers_does_not_wait() {
        let (_silent, at) = listen().await;
        let transport = TcpTransport(shared(&[(B, at)]));
        let started = Instant::now();
        for seq in 0..10 {
            let _ = transport.send(B, frame(seq)).await;
        }
        assert!(started.elapsed() < Duration::from_secs(1));
    }

    #[tokio::test]
    async fn sends_fail_at_once_after_a_failed_dial_and_resume_when_the_peer_is_heard() {
        let (gone, at) = listen().await;
        drop(gone);
        let transport = TcpTransport(shared(&[(B, at)]));
        wait_until("the dial to fail", || !transport.0.peers()[&B].reachable).await;
        assert!(transport.send(B, frame(1)).await.is_err());
        assert!(transport.send(C, frame(1)).await.is_err(), "no address");

        // The peer comes back elsewhere, and says so by dialing this node.
        let (back, at) = listen().await;
        transport.0.meet(&hello(B, at), None).expect("admitted");
        let mut b = accept_as_b(&back, at).await;
        wait_until("the link", || transport.0.peers()[&B].reachable).await;
        transport.send(B, frame(2)).await.expect("queued");
        assert_eq!(next_seq(&mut b).await, 2, "the refused frame is not sent");
    }

    #[tokio::test]
    async fn frames_keep_their_order_across_a_full_queue() {
        let (listener, at) = listen().await;
        let transport = TcpTransport(shared(&[(B, at)]));
        let mut sent = Vec::new();
        for seq in 0..2 * OUTBOUND_CAPACITY as u64 {
            if transport.send(B, frame(seq)).await.is_ok() {
                sent.push(seq);
            }
        }
        assert_eq!(sent.len(), OUTBOUND_CAPACITY, "past the queue sends fail");
        let mut b = accept_as_b(&listener, at).await;
        let last = sent.pop().expect("a frame");
        for seq in sent {
            assert_eq!(next_seq(&mut b).await, seq);
        }
        transport.send(B, frame(9_999)).await.expect("room again");
        assert_eq!(next_seq(&mut b).await, last);
        assert_eq!(next_seq(&mut b).await, 9_999);
    }

    /// The old host died without closing the connection.
    #[tokio::test]
    async fn a_peer_that_moves_is_dialed_at_its_new_address() {
        let (old, old_at) = listen().await;
        let transport = TcpTransport(shared(&[(B, old_at)]));
        let _dead = accept_as_b(&old, old_at).await;
        wait_until("the first link", || transport.0.peers()[&B].first_hand).await;

        // Another node's older word does not cut a live connection.
        transport.0.learn(B, addr(1), false);
        assert_eq!(transport.0.addr(B), Some(old_at));

        let (new, new_at) = listen().await;
        transport.0.meet(&hello(B, new_at), None).expect("admitted");
        let mut b = accept_as_b(&new, new_at).await;
        transport.send(B, frame(7)).await.expect("queued");
        assert_eq!(next_seq(&mut b).await, 7);
    }

    #[tokio::test(start_paused = true)]
    async fn a_connection_whose_peer_falls_silent_ends_and_one_that_shows_life_stays() {
        let shared = shared(&[]);
        let (near, mut far) = tokio::io::duplex(1 << 20);
        let (_queue, mut frames) = mpsc::channel(1);
        let started = Instant::now();
        let alive = 3 * SILENCE_TIMEOUT;
        let peer = async {
            timeout(alive, show_alive(&mut far)).await.unwrap_err();
            std::future::pending::<()>().await;
        };
        tokio::select! {
            () = write_frames(Box::new(near), &mut frames, &shared) => {}
            () = peer => {}
        }
        let lasted = started.elapsed();
        assert!(
            lasted >= alive && lasted <= alive + SILENCE_TIMEOUT,
            "{lasted:?}"
        );
    }

    // --- Accepting ---

    /// Out of descriptors at the first accept.
    struct Exhausted(TcpListener, AtomicBool);
    impl Listen for Exhausted {
        async fn accept(&self) -> io::Result<TcpStream> {
            if !self.1.swap(true, Ordering::Relaxed) {
                return Err(io::Error::other("too many open files"));
            }
            Listen::accept(&self.0).await
        }
    }

    #[tokio::test]
    async fn a_failed_accept_does_not_leave_the_node_deaf() {
        let (listener, at) = listen().await;
        let shared = shared(&[]);
        let listener = Exhausted(listener, AtomicBool::new(false));
        shared.spawn(accept(listener, Arc::clone(&shared)));
        let mut stream: Stream = Box::new(TcpStream::connect(at).await.unwrap());
        write_json(&mut stream, &hello(B, addr(1))).await.unwrap();
        let answer = soon("an answer", read_hello(&mut stream)).await;
        assert_eq!(answer.expect("a hello").node, ME);
        assert!(reports(&shared)[0].contains("too many open files"));
    }

    /// A stranger that opens connections and says nothing costs a bounded number
    /// of them, and an admitted peer counts for none.
    #[tokio::test]
    async fn unfinished_handshakes_are_bounded_and_the_next_peer_waits() {
        let (listener, at) = listen().await;
        let shared = shared(&[]);
        let all = Arc::clone(&shared.handshakes)
            .acquire_many_owned(MAX_HANDSHAKES as u32)
            .await
            .unwrap();
        shared.spawn(accept(listener, Arc::clone(&shared)));
        let mut stream: Stream = Box::new(TcpStream::connect(at).await.unwrap());
        write_json(&mut stream, &hello(B, addr(1))).await.unwrap();
        let early = timeout(Duration::from_millis(100), read_hello(&mut stream)).await;
        assert!(early.is_err(), "served past the bound");

        drop(all);
        let answer = soon("an answer", read_hello(&mut stream)).await;
        assert_eq!(answer.expect("a hello").node, ME);
        // The one permit out is the accept loop's, for the next connection.
        wait_until("the permit back", || {
            shared.handshakes.available_permits() == MAX_HANDSHAKES - 1
        })
        .await;
        let _silent = TcpStream::connect(at).await.unwrap();
        wait_until("the silent peer to hold one", || {
            shared.handshakes.available_permits() == MAX_HANDSHAKES - 2
        })
        .await;
    }

    /// No address is known, so nothing is dialed until the name resolves.
    #[tokio::test(start_paused = true)]
    async fn a_peer_whose_name_resolves_late_is_learned_then() {
        let shared = shared(&[]);
        let lookups = std::sync::atomic::AtomicU32::new(0);
        let lookup = || {
            let nth = lookups.fetch_add(1, Ordering::Relaxed);
            async move { (nth == 2).then_some(addr(7402)) }
        };
        learn_once_found(Arc::clone(&shared), B, lookup).await;
        assert_eq!(lookups.load(Ordering::Relaxed), 3);
        assert_eq!(shared.addr(B), Some(addr(7402)));
    }

    // --- The handshake ---

    /// Both ends' reports after node B, configured by `tune`, dials this node.
    async fn refused(tune: impl FnOnce(&mut TcpConfig)) -> (Vec<String>, Vec<String>) {
        let (listener, at) = listen().await;
        let me = shared(&[]);
        me.spawn(accept(listener, Arc::clone(&me)));
        let mut b = config(B, &[(ME, at)]);
        tune(&mut b);
        let b = Shared::new(b, async_channel::unbounded().0);
        wait_until("both reports", || {
            !reports(&me).is_empty() && !reports(&b).is_empty()
        })
        .await;
        // The link keeps dialing, and says it once.
        tokio::time::sleep(3 * FIRST_RETRY).await;
        (reports(&me), reports(&b))
    }

    #[tokio::test]
    async fn both_ends_report_a_refusal_once_with_its_reason() {
        let (me, b) = refused(|b| b.cluster_secret = Some("another".to_string())).await;
        assert_eq!((me.len(), b.len()), (1, 1));
        assert!(me[0].contains("refused a peer at 127.0.0.1: cluster secret"));
        assert!(b[0].contains("cannot associate") && b[0].contains("cluster secret"));
        assert!(![me, b].concat().concat().contains("another"), "the secret");

        let (me, b) = refused(|b| b.codec = Codec::Postcard).await;
        for report in [&me[0], &b[0]] {
            assert!(report.contains("json") && report.contains("postcard"));
        }
    }

    /// Dial this node with a hand-written hello, and return what it answers.
    async fn answer(me: &Arc<Shared>, hello: serde_json::Value) -> serde_json::Value {
        let (listener, at) = listen().await;
        me.spawn(accept(listener, Arc::clone(me)));
        let mut stream: Stream = Box::new(TcpStream::connect(at).await.unwrap());
        write_json(&mut stream, &hello).await.unwrap();
        let bytes = soon("an answer", read(&mut stream, MAX_HELLO_BYTES)).await;
        serde_json::from_slice(&bytes.expect("an answer")).unwrap()
    }

    /// A later version may hold other fields: the version is judged without
    /// them, and before a secret that is wrong too.
    #[tokio::test]
    async fn a_hello_of_another_version_and_shape_is_refused_by_both_versions() {
        let own = format!("v{}", WIRE.version());
        for hello in [
            serde_json::json!({"version": 9, "identity": {"id": "two"}}),
            serde_json::json!({"version": 9, "node": 2, "advertise_addr": "127.0.0.1:1",
                "codec_name": "json", "cluster_secret": "wrong"}),
        ] {
            let me = shared(&[]);
            let answer = answer(&me, hello).await;
            assert_eq!(answer["version"], WIRE.version());
            assert!(answer.get("cluster_secret").is_none());
            wait_until("the report", || !reports(&me).is_empty()).await;
            let refused = answer["refused"].as_str().expect("a refusal").to_string();
            for text in [refused, reports(&me)[0].clone()] {
                let named = ["actor.wire", "v9", &own].iter().all(|&s| text.contains(s));
                assert!(named, "{text}");
            }
        }
    }

    #[tokio::test]
    async fn a_dialer_names_both_versions_when_the_answer_is_another_versions() {
        let (listener, at) = listen().await;
        let me = shared(&[(B, at)]);
        let mut stream: Stream = Box::new(TcpListener::accept(&listener).await.unwrap().0);
        read_hello(&mut stream).await.unwrap();
        let refusal = serde_json::json!({"version": 9, "sorry": true});
        write_json(&mut stream, &refusal).await.unwrap();
        wait_until("the report", || !reports(&me).is_empty()).await;
        let report = &reports(&me)[0];
        assert!(report.contains("actor.wire: found v9"), "{report}");
    }

    #[tokio::test]
    async fn a_peer_admitted_teaches_its_address() {
        let shared = shared(&[]);
        shared.meet(&hello(C, addr(7403)), None).expect("admitted");
        assert_eq!(shared.table().last(), Some(&(C, addr(7403))));
    }

    #[tokio::test]
    async fn a_dial_that_reaches_another_node_is_refused() {
        assert!(shared(&[]).meet(&hello(C, addr(7403)), Some(B)).is_err());
    }

    #[tokio::test]
    async fn no_claim_moves_this_nodes_own_address_and_a_peers_own_word_wins() {
        let shared = shared(&[(ME, addr(9999)), (B, addr(1))]);
        shared.learn(ME, addr(8888), true);
        shared.learn(B, addr(2), false);
        assert_eq!(shared.table(), [(ME, addr(7401)), (B, addr(2))]);
        shared.learn(B, addr(3), true);
        shared.learn(B, addr(4), false);
        assert_eq!(shared.table()[1], (B, addr(3)));
    }

    #[tokio::test(start_paused = true)]
    async fn a_report_repeats_only_after_an_interval_and_new_ones_are_bounded() {
        let shared = shared(&[]);
        assert!(shared.report("a".to_string()));
        assert!(!shared.report("a".to_string()));
        tokio::time::advance(REPORT_INTERVAL).await;
        assert!(shared.report("a".to_string()));
        let printed = (0..2 * MAX_REPORTS).filter(|i| shared.report(i.to_string()));
        assert_eq!(printed.count(), MAX_REPORTS - 1);
    }
}
