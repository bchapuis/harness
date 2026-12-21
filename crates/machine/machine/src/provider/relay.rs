//! The relay (machine §3.5): a channel to a persistent machine's guest,
//! opened from another process of the cluster.
//!
//! A guest answers only on the node that runs its machine. A node
//! [`serve`]s a relay so that a gateway on another host reaches it: the
//! gateway opens a connection through its [`Relays`], names the machine, and
//! from the node's answer on the connection is a channel of the host-guest
//! wire (machine-host §3.2), which the node copies in both directions without
//! reading it. Only a node knows whether a machine runs on it, so a gateway asks
//! the nodes in turn.
//!
//! The opener writes the format's stamp, the cluster secret, and the machine's
//! key. The node answers with the stamp, a verdict byte, and a reason. Each
//! field is a `u32` little-endian length, then its bytes. A relay is as
//! trusted as the cluster's transport: the secret crosses in the clear, so
//! both belong on a network the operator controls (machine §10).

use std::collections::BTreeMap;
use std::future::Future;
use std::io;
use std::sync::Arc;
use std::sync::Mutex;
use std::time::Duration;

use entity::EntityId;
use machine_host::Duplex;
use machine_host::HostError;
use machine_proto::ChannelRequest;
use machine_proto::aio;
use tokio::io::AsyncRead;
use tokio::io::AsyncReadExt;
use tokio::io::AsyncWrite;
use tokio::io::AsyncWriteExt;
use tokio::net::TcpListener;
use tokio::net::TcpStream;

use crate::machine::MACHINE_TYPE;

/// The relay's format (compatibility §4). Both ends write the stamp first and
/// read the other's before anything else.
const RELAY: compatibility::Stamp =
    compatibility::Stamp::new(b"MCRLAY", compatibility::Format::new("machine.relay", 1));

/// A stamp on the wire: the magic, then the version.
const STAMP_BYTES: usize = 8;

/// The longest field either end reads: a secret, a key, or a reason.
const MAX_FIELD_BYTES: usize = 4096;

/// How long the exchange before the channel may take, at either end.
const TIMEOUT: Duration = Duration::from_secs(10);

/// How long a guest may take to answer the node's dial: less than
/// [`TIMEOUT`], so the opener hears why it gets no channel.
const DIAL_TIMEOUT: Duration = Duration::from_secs(8);

const OPEN: u8 = 0;
const GONE: u8 = 1;
const REFUSED: u8 = 2;

/// Why a relay gave no channel, split by what the opener does next.
#[derive(Debug)]
enum RelayError {
    /// The node does not run the machine: another node may.
    Gone,
    /// The node refused the opener, or cannot reach a guest it runs.
    Refused(String),
    /// The node did not answer.
    Lost(io::Error),
}

impl From<io::Error> for RelayError {
    fn from(e: io::Error) -> RelayError {
        RelayError::Lost(e)
    }
}

/// The relays of a cluster's nodes, as a gateway holds them.
pub struct Relays {
    /// Each node's relay, as a `host:port`.
    nodes: Vec<String>,
    secret: String,
    /// The relay that last gave each machine a channel, asked first. A hint:
    /// a machine moves with its entity's leadership.
    found: Mutex<BTreeMap<String, usize>>,
}

impl Relays {
    /// The relays at `nodes`, each a `host:port`, opened with the cluster's
    /// `secret`.
    pub fn new(nodes: Vec<String>, secret: impl Into<String>) -> Relays {
        Relays {
            nodes,
            secret: secret.into(),
            found: Mutex::default(),
        }
    }

    /// Open a channel of `kind` to `machine`'s guest, on whichever node
    /// runs the machine. `NotFound` when none does, or none that answers.
    pub async fn open(
        &self,
        machine: &EntityId,
        kind: &ChannelRequest,
    ) -> io::Result<Box<dyn Duplex>> {
        let hint = self.found.lock().unwrap().get(machine.key()).copied();
        let others = (0..self.nodes.len()).filter(|node| Some(*node) != hint);
        let mut failures = Vec::new();
        for node in hint.into_iter().chain(others) {
            let address = &self.nodes[node];
            match open(address, &self.secret, machine, kind).await {
                Ok(channel) => {
                    let mut found = self.found.lock().unwrap();
                    found.insert(machine.key().to_string(), node);
                    return Ok(channel);
                }
                Err(RelayError::Gone) => {}
                Err(RelayError::Refused(e)) => failures.push(format!("{address} refused: {e}")),
                Err(RelayError::Lost(e)) => failures.push(format!("{address} did not answer: {e}")),
            }
        }
        self.found.lock().unwrap().remove(machine.key());
        let why = match failures.is_empty() {
            true => "no node runs it now".to_string(),
            false => failures.join("; "),
        };
        Err(io::Error::new(
            io::ErrorKind::NotFound,
            format!("{machine}: {why}"),
        ))
    }
}

/// Open a channel of `kind` to `machine`'s guest through the relay at
/// `node`.
async fn open(
    node: &str,
    secret: &str,
    machine: &EntityId,
    kind: &ChannelRequest,
) -> Result<Box<dyn Duplex>, RelayError> {
    let opening = async {
        let mut stream = TcpStream::connect(node).await?;
        // A session's keystrokes are small writes.
        stream.set_nodelay(true)?;
        ask(&mut stream, secret, machine.key()).await?;
        aio::open(&mut stream, kind).await?;
        Ok(Box::new(stream) as Box<dyn Duplex>)
    };
    let timed_out = |_| RelayError::Lost(io::ErrorKind::TimedOut.into());
    tokio::time::timeout(TIMEOUT, opening)
        .await
        .map_err(timed_out)?
}

/// The opener's half of the exchange: past it, `stream` reaches the guest.
async fn ask(
    stream: &mut (impl AsyncRead + AsyncWrite + Unpin),
    secret: &str,
    key: &str,
) -> Result<(), RelayError> {
    stream.write_all(&RELAY.stamp(&[])).await?;
    write_field(stream, secret.as_bytes()).await?;
    write_field(stream, key.as_bytes()).await?;
    stream.flush().await?;
    read_stamp(stream).await?.map_err(RelayError::Refused)?;
    let verdict = stream.read_u8().await?;
    let reason = String::from_utf8_lossy(&read_field(stream).await?).into_owned();
    match verdict {
        OPEN => Ok(()),
        GONE => Err(RelayError::Gone),
        _ => Err(RelayError::Refused(reason)),
    }
}

/// Serve relayed channels on `listener` until dropped. `connect_guest` gives a
/// stream to the guest of a machine this node runs, [`HostError::Gone`] for
/// one it does not.
pub async fn serve<F, Fut>(listener: TcpListener, secret: String, connect_guest: F)
where
    F: Fn(EntityId) -> Fut + Send + Sync + 'static,
    Fut: Future<Output = Result<Box<dyn Duplex>, HostError>> + Send,
{
    let shared = Arc::new((secret, connect_guest));
    loop {
        let Ok((stream, _)) = listener.accept().await else {
            // Out of descriptors, most likely: let some close.
            tokio::time::sleep(Duration::from_millis(100)).await;
            continue;
        };
        let shared = Arc::clone(&shared);
        tokio::spawn(async move {
            let _ = stream.set_nodelay(true);
            // A failure here is the opener's to report: it holds the reason.
            let _ = answer(stream, &shared.0, &shared.1).await;
        });
    }
}

/// The node's half: answer one opener, then carry its channel to the end.
async fn answer<F, Fut>(
    mut stream: impl AsyncRead + AsyncWrite + Unpin,
    secret: &str,
    connect_guest: &F,
) -> io::Result<()>
where
    F: Fn(EntityId) -> Fut,
    Fut: Future<Output = Result<Box<dyn Duplex>, HostError>>,
{
    let asked = async {
        if let Err(refusal) = read_stamp(&mut stream).await? {
            return Ok(Err(refusal));
        }
        let offered = read_field(&mut stream).await?;
        let key = read_field(&mut stream).await?;
        io::Result::Ok(Ok((offered, key)))
    };
    // An opener that says nothing holds no task open.
    let asked = tokio::time::timeout(TIMEOUT, asked).await??;
    let guest = match asked {
        Err(refusal) => Err((REFUSED, refusal)),
        Ok((offered, _)) if !same(&offered, secret.as_bytes()) => Err((
            REFUSED,
            "the cluster secret does not match this node's".to_string(),
        )),
        Ok((_, key)) => {
            let key = String::from_utf8_lossy(&key).into_owned();
            let dial = connect_guest(EntityId::new(MACHINE_TYPE, key));
            match tokio::time::timeout(DIAL_TIMEOUT, dial).await {
                Ok(Ok(guest)) => Ok(guest),
                Ok(Err(HostError::Gone(e))) => Err((GONE, e)),
                Ok(Err(HostError::Mechanism(e))) => Err((REFUSED, e)),
                Err(_) => Err((
                    REFUSED,
                    format!("the machine's guest did not answer within {DIAL_TIMEOUT:?}"),
                )),
            }
        }
    };
    let (verdict, reason) = match &guest {
        Ok(_) => (OPEN, ""),
        Err((verdict, reason)) => (*verdict, reason.as_str()),
    };
    let answering = async {
        stream.write_all(&RELAY.stamp(&[verdict])).await?;
        // A reason is cut to what the opener reads.
        let reason = reason.as_bytes();
        write_field(&mut stream, &reason[..reason.len().min(MAX_FIELD_BYTES)]).await?;
        stream.flush().await
    };
    tokio::time::timeout(TIMEOUT, answering).await??;
    if let Ok(guest) = guest {
        // The channel ends when either end closes: the wire carries its own
        // end of input, so a closed direction is a finished channel.
        let (mut from_opener, mut to_opener) = tokio::io::split(stream);
        let (mut from_guest, mut to_guest) = tokio::io::split(guest);
        tokio::select! {
            _ = tokio::io::copy(&mut from_opener, &mut to_guest) => {}
            _ = tokio::io::copy(&mut from_guest, &mut to_opener) => {}
        }
    }
    Ok(())
}

/// The other end's stamp: `Ok` when this build admits it, and the refusal's
/// wording, intact, when it does not (compatibility §3.3).
async fn read_stamp(stream: &mut (impl AsyncRead + Unpin)) -> io::Result<Result<(), String>> {
    let mut stamp = [0u8; STAMP_BYTES];
    stream.read_exact(&mut stamp).await?;
    Ok(RELAY.unstamp(&stamp).map(drop).map_err(|e| e.to_string()))
}

async fn write_field(stream: &mut (impl AsyncWrite + Unpin), body: &[u8]) -> io::Result<()> {
    stream.write_all(&(body.len() as u32).to_le_bytes()).await?;
    stream.write_all(body).await
}

/// One field, refused over [`MAX_FIELD_BYTES`] before it is allocated.
async fn read_field(stream: &mut (impl AsyncRead + Unpin)) -> io::Result<Vec<u8>> {
    let len = stream.read_u32_le().await? as usize;
    if len > MAX_FIELD_BYTES {
        return Err(io::Error::other(format!(
            "relay field of {len} bytes exceeds the {MAX_FIELD_BYTES}-byte cap"
        )));
    }
    let mut body = vec![0u8; len];
    stream.read_exact(&mut body).await?;
    Ok(body)
}

/// Whether two secrets are equal, in time that depends on their lengths only.
fn same(offered: &[u8], secret: &[u8]) -> bool {
    let differ = offered
        .iter()
        .zip(secret)
        .fold(0, |acc, (a, b)| acc | (a ^ b));
    offered.len() == secret.len() && differ == 0
}

#[cfg(test)]
mod tests {
    use machine_proto::Frame;
    use tokio::io::DuplexStream;

    use super::*;

    const SECRET: &str = "s3cret";

    /// A node that runs `dev-box` alone, whose guest end is `guest`.
    fn node(guest: DuplexStream) -> impl Fn(EntityId) -> Dialed {
        let guest = std::sync::Mutex::new(Some(guest));
        move |machine| {
            let guest = match machine.key() {
                "dev-box" => Ok(Box::new(guest.lock().unwrap().take().unwrap()) as Box<dyn Duplex>),
                "broken" => Err(HostError::Mechanism("the socket is gone".to_string())),
                other => Err(HostError::Gone(format!("no machine {other}"))),
            };
            Box::pin(async move { guest })
        }
    }

    type Dialed = std::pin::Pin<Box<dyn Future<Output = Result<Box<dyn Duplex>, HostError>>>>;

    #[tokio::test]
    async fn a_relayed_channel_carries_the_wire_both_ways() {
        let (mut opener, served) = tokio::io::duplex(1 << 16);
        let (host, mut guest) = tokio::io::duplex(1 << 16);
        let node = node(host);
        let serving = answer(served, SECRET, &node);
        let using = async {
            ask(&mut opener, SECRET, "dev-box").await.expect("open");
            let kind = ChannelRequest::Exec {
                argv: vec!["true".to_string()],
                env: Vec::new(),
            };
            aio::open(&mut opener, &kind).await.expect("header");
            assert_eq!(aio::accept(&mut guest).await.expect("header"), kind);
            aio::send(&mut opener, &Frame::Data(b"in".to_vec()))
                .await
                .expect("send");
            assert_eq!(
                aio::recv(&mut guest).await.expect("recv"),
                Frame::Data(b"in".to_vec())
            );
            aio::send(&mut guest, &Frame::ExitStatus(7))
                .await
                .expect("send");
            assert_eq!(
                aio::recv(&mut opener).await.expect("recv"),
                Frame::ExitStatus(7)
            );
            // The opener leaves, and the guest's stream ends with it.
            drop(opener);
            assert!(aio::recv(&mut guest).await.is_err());
        };
        let (served, ()) = tokio::join!(serving, using);
        served.expect("served");
    }

    #[tokio::test]
    async fn a_node_names_why_it_gives_no_channel() {
        let ask_for = |secret: &'static str, key: &'static str| async move {
            let (mut opener, served) = tokio::io::duplex(1 << 16);
            let (host, _guest) = tokio::io::duplex(1 << 16);
            let node = node(host);
            let (_, answered) =
                tokio::join!(answer(served, SECRET, &node), ask(&mut opener, secret, key));
            answered.expect_err("no channel")
        };
        let gone = ask_for(SECRET, "elsewhere").await;
        assert!(matches!(&gone, RelayError::Gone), "{gone:?}");
        let broken = ask_for(SECRET, "broken").await;
        assert!(
            matches!(&broken, RelayError::Refused(e) if e.contains("socket")),
            "{broken:?}"
        );
        // A wrong secret reaches no guest: the node holds one it never gives.
        let wrong = ask_for("guess", "dev-box").await;
        assert!(
            matches!(&wrong, RelayError::Refused(e) if e.contains("secret")),
            "{wrong:?}"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn a_guest_that_never_answers_is_a_refusal_the_opener_hears() {
        let (mut opener, served) = tokio::io::duplex(1 << 16);
        let silent = |_| std::future::pending::<Result<Box<dyn Duplex>, HostError>>();
        let exchange = async {
            tokio::join!(
                answer(served, SECRET, &silent),
                // The opener's own bound, as `open` sets it.
                tokio::time::timeout(TIMEOUT, ask(&mut opener, SECRET, "dev-box")),
            )
        };
        let ended = tokio::time::timeout(Duration::from_secs(3600), exchange).await;
        let (served, asked) = ended.expect("the node bounds the dial");
        served.expect("served");
        let refused = asked.expect("before the opener gives up");
        assert!(
            matches!(&refused, Err(RelayError::Refused(e)) if e.contains("did not answer")),
            "{refused:?}"
        );
    }

    #[tokio::test]
    async fn another_version_is_refused_by_name_at_either_end() {
        let later = [b"MCRLAY".as_slice(), &2u16.to_le_bytes()].concat();
        let wording = "machine.relay: found v2, this build reads v1";

        // A node hears a later opener, and says so in its answer.
        let (mut opener, served) = tokio::io::duplex(1 << 16);
        let (host, _guest) = tokio::io::duplex(1 << 16);
        let node = node(host);
        let speaking = async {
            opener.write_all(&later).await.expect("stamp");
            let mut answer = Vec::new();
            opener.read_to_end(&mut answer).await.expect("answer");
            answer
        };
        let (served, answer) = tokio::join!(answer(served, SECRET, &node), speaking);
        served.expect("served");
        assert!(String::from_utf8_lossy(&answer).contains(wording));

        // An opener hears a later node, and reads no verdict from it.
        let (mut opener, mut served) = tokio::io::duplex(1 << 16);
        served.write_all(&later).await.expect("stamp");
        let refused = ask(&mut opener, SECRET, "dev-box")
            .await
            .expect_err("refused");
        assert!(
            matches!(&refused, RelayError::Refused(e) if e == wording),
            "{refused:?}"
        );
    }

    /// A relay on a loopback port, for a node whose guest answers `dev-box`
    /// with one frame, or that runs no machine.
    async fn relay(runs_the_machine: bool) -> String {
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let address = listener.local_addr().expect("address").to_string();
        let connect_guest = move |machine: EntityId| async move {
            if !runs_the_machine {
                return Err(HostError::Gone(format!("no machine {machine}")));
            }
            let (host, mut guest) = tokio::io::duplex(1 << 16);
            tokio::spawn(async move {
                let _ = aio::accept(&mut guest).await;
                let _ = aio::send(&mut guest, &Frame::ExitStatus(0)).await;
            });
            Ok(Box::new(host) as Box<dyn Duplex>)
        };
        tokio::spawn(serve(listener, SECRET.to_string(), connect_guest));
        address
    }

    #[tokio::test]
    async fn a_door_finds_the_node_that_runs_the_machine() {
        let machine = EntityId::new(MACHINE_TYPE, "dev-box");
        // A node that is down, one that does not run the machine, and one
        // that does.
        let down = {
            let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
            listener.local_addr().expect("address").to_string()
        };
        let nodes = vec![down.clone(), relay(false).await, relay(true).await];
        let relays = Relays::new(nodes, SECRET);
        for _ in 0..2 {
            let mut channel = relays
                .open(&machine, &ChannelRequest::Sftp)
                .await
                .expect("open");
            assert_eq!(
                aio::recv(&mut channel).await.expect("recv"),
                Frame::ExitStatus(0)
            );
        }
        // The second open asked the node that answered the first, first.
        assert_eq!(relays.found.lock().unwrap().get("dev-box"), Some(&2));

        let nowhere = Relays::new(vec![relay(false).await], SECRET);
        let Err(absent) = nowhere.open(&machine, &ChannelRequest::Sftp).await else {
            panic!("no node runs the machine");
        };
        assert_eq!(absent.kind(), io::ErrorKind::NotFound);
        assert!(absent.to_string().contains("no node runs it"), "{absent}");

        let unanswered = Relays::new(vec![down, relay(true).await], "guess");
        let Err(refused) = unanswered.open(&machine, &ChannelRequest::Sftp).await else {
            panic!("the secret is wrong");
        };
        let refused = refused.to_string();
        assert!(
            refused.contains("did not answer") && refused.contains("secret"),
            "{refused}"
        );
    }
}
