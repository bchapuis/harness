//! The gateway over an in-memory connection (machine-gateway §4): a `russh`
//! client against a fake authority and a fake guest, reached directly
//! or, as the gateway's process reaches it, through a node's relay.

use std::sync::Arc;
use std::sync::Mutex;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;
use std::time::Duration;

use entity::EntityId;
use machine::relay;
use machine::relay::Relays;
use machine_gateway::ChannelBackend;
use machine_gateway::ChannelRequest;
use machine_gateway::Duplex;
use machine_gateway::GatewayError;
use machine_gateway::GatewayKeys;
use machine_gateway::MachineAuthority;
use machine_gateway::serve_connection;
use machine_proto::Frame;
use machine_proto::aio;
use russh::client::DisconnectReason;
use russh::keys::HashAlg;
use russh::keys::PrivateKey;
use russh::keys::PrivateKeyWithHashAlg;
use russh::keys::PublicKey;
use russh::keys::ssh_key::private::Ed25519Keypair;

/// The one key the machine authorizes.
const AUTHORIZED_KEY: &str = "\
-----BEGIN OPENSSH PRIVATE KEY-----
b3BlbnNzaC1rZXktdjEAAAAABG5vbmUAAAAEbm9uZQAAAAAAAAABAAAAMwAAAAtzc2gtZW
QyNTUxOQAAACBJM2WHRMLw0fKPGWP2mmVBRD3DTAcGK6jCtWL0yXqzaAAAAKAu8iAILvIg
CAAAAAtzc2gtZWQyNTUxOQAAACBJM2WHRMLw0fKPGWP2mmVBRD3DTAcGK6jCtWL0yXqzaA
AAAEAVrEEWPp1lhv6G3mtHwBtk0BlYyjvb7fRAfrxjWL6L4UkzZYdEwvDR8o8ZY/aaZUFE
PcNMBwYrqMK1YvTJerNoAAAAFm1hY2hpbmUtZnJvbnRkb29yLXRlc3QBAgMEBQYH
-----END OPENSSH PRIVATE KEY-----
";

/// A key the machine does not authorize.
const UNAUTHORIZED_KEY: &str = "\
-----BEGIN OPENSSH PRIVATE KEY-----
b3BlbnNzaC1rZXktdjEAAAAABG5vbmUAAAAEbm9uZQAAAAAAAAABAAAAMwAAAAtzc2gtZW
QyNTUxOQAAACCTfV+36VnaeUenY9GYyqzbuxopHNufuQwx/lic05fqZAAAAJAZuAviGbgL
4gAAAAtzc2gtZWQyNTUxOQAAACCTfV+36VnaeUenY9GYyqzbuxopHNufuQwx/lic05fqZA
AAAEA9VtUelLgNyMIysLgL4Lvi83hTCyRjWcrPJELCgg9Q3pN9X7fpWdp5R6dj0ZjKrNu7
Gikc25+5DDH+WJzTl+pkAAAACXdyb25nLWtleQECAwQ=
-----END OPENSSH PRIVATE KEY-----
";

const HOST_KEY_SEED: [u8; 32] = [7; 32];

fn key(openssh: &str) -> PrivateKey {
    PrivateKey::from_openssh(openssh).expect("a key")
}

/// Holds [`AUTHORIZED_KEY`] as the one authorized line, as a journal would
/// (comment included), and records what it journals. With a `refusal`, every
/// attach fails with it.
#[derive(Default)]
struct Authority {
    refusal: Option<&'static str>,
    /// The machine answers the read that gives the host key, and no later
    /// one.
    lost_after_the_handshake: bool,
    reads: AtomicUsize,
    attached: Mutex<Vec<String>>,
    detached: Mutex<Vec<u64>>,
}

impl MachineAuthority for Authority {
    async fn keys(&self, _machine: &EntityId) -> Result<GatewayKeys, GatewayError> {
        if self.reads.fetch_add(1, Ordering::SeqCst) > 0 && self.lost_after_the_handshake {
            return Err(GatewayError("machine/dev-box: no leader".to_string()));
        }
        let line = key(AUTHORIZED_KEY).public_key().to_openssh();
        Ok(GatewayKeys {
            host_key_seed: HOST_KEY_SEED.to_vec(),
            authorized_keys: vec![line.expect("a public key line")],
        })
    }

    async fn attach(&self, _machine: &EntityId, principal: &str) -> Result<u64, GatewayError> {
        if let Some(refusal) = self.refusal {
            return Err(GatewayError(refusal.to_string()));
        }
        let mut attached = self.attached.lock().unwrap();
        attached.push(principal.to_string());
        Ok(attached.len() as u64)
    }

    async fn detach(&self, _machine: &EntityId, attachment: u64) {
        self.detached.lock().unwrap().push(attachment);
    }
}

/// A guest that answers an exec with its command line and status 0, or,
/// if `dead`, hangs up without a word.
struct Guest {
    dead: bool,
}

impl ChannelBackend for Guest {
    async fn open(
        &self,
        _machine: &EntityId,
        kind: ChannelRequest,
    ) -> std::io::Result<Box<dyn Duplex>> {
        let (gateway, mut guest) = tokio::io::duplex(64 * 1024);
        if let (false, ChannelRequest::Exec { argv, .. }) = (self.dead, kind) {
            let ran = format!("guest ran: {}\n", argv.join(" "));
            aio::send(&mut guest, &Frame::Data(ran.into_bytes())).await?;
            aio::send(&mut guest, &Frame::ExitStatus(0)).await?;
        }
        Ok(Box::new(gateway))
    }
}

/// The guest half as the gateway's process supplies it: the nodes' relays.
struct Relayed(Relays);

impl ChannelBackend for Relayed {
    async fn open(
        &self,
        machine: &EntityId,
        kind: ChannelRequest,
    ) -> std::io::Result<Box<dyn Duplex>> {
        self.0.open(machine, &kind).await
    }
}

/// A node's relay on a loopback port. Its guest answers an exec as
/// [`Guest`] does, and stays until the gateway hangs up.
async fn node(secret: &str) -> String {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await;
    let listener = listener.expect("bind");
    let address = listener.local_addr().expect("address").to_string();
    let dial = |_machine: EntityId| async {
        let (host, mut guest) = tokio::io::duplex(64 * 1024);
        tokio::spawn(async move {
            let Ok(ChannelRequest::Exec { argv, .. }) = aio::accept(&mut guest).await else {
                return;
            };
            let ran = format!("guest ran: {}\n", argv.join(" "));
            let _ = aio::send(&mut guest, &Frame::Data(ran.into_bytes())).await;
            let _ = aio::send(&mut guest, &Frame::ExitStatus(0)).await;
            while aio::recv(&mut guest).await.is_ok() {}
        });
        Ok(Box::new(host) as Box<dyn Duplex>)
    };
    tokio::spawn(relay::serve(listener, secret.to_string(), dial));
    address
}

/// Records the host key the server presents and the reason it disconnects.
#[derive(Clone, Default)]
struct Client {
    host_key: Arc<Mutex<Option<PublicKey>>>,
    disconnect: Arc<Mutex<Option<String>>>,
}

impl russh::client::Handler for Client {
    type Error = russh::Error;

    async fn check_server_key(&mut self, key: &PublicKey) -> Result<bool, Self::Error> {
        *self.host_key.lock().unwrap() = Some(key.clone());
        Ok(true)
    }

    async fn disconnected(
        &mut self,
        reason: DisconnectReason<Self::Error>,
    ) -> Result<(), Self::Error> {
        match reason {
            DisconnectReason::ReceivedDisconnect(info) => {
                *self.disconnect.lock().unwrap() = Some(info.message);
                Ok(())
            }
            DisconnectReason::Error(e) => Err(e),
        }
    }
}

/// Serve one connection, and authenticate on it as `alice` with `client_key`.
/// Returns the client, its session, and whether it authenticated.
async fn connect(
    authority: &Arc<Authority>,
    guest: impl ChannelBackend,
    client_key: &str,
) -> (Client, russh::client::Handle<Client>, bool) {
    let (client_side, server_side) = tokio::io::duplex(64 * 1024);
    let machine = EntityId::new("machine.Machine", "dev-box");
    tokio::spawn(serve_connection(
        server_side,
        machine,
        Arc::clone(authority),
        Arc::new(guest),
    ));
    let client = Client::default();
    let config = Arc::new(russh::client::Config::default());
    let mut session = russh::client::connect_stream(config, client_side, client.clone())
        .await
        .expect("handshake");
    let client_key = PrivateKeyWithHashAlg::new(Arc::new(key(client_key)), None);
    let auth = session.authenticate_publickey("alice", client_key).await;
    (client, session, auth.expect("auth").success())
}

/// Run `echo hi` and return its output and exit status.
async fn exec(session: &russh::client::Handle<Client>) -> (String, Option<u32>) {
    let mut channel = session.channel_open_session().await.expect("session");
    channel.exec(true, "echo hi").await.expect("exec");
    let (mut stdout, mut status) = (Vec::new(), None);
    loop {
        match channel.wait().await {
            Some(russh::ChannelMsg::Data { data }) => stdout.extend_from_slice(&data),
            Some(russh::ChannelMsg::ExitStatus { exit_status }) => status = Some(exit_status),
            Some(russh::ChannelMsg::Eof | russh::ChannelMsg::Close) | None => break,
            _ => {}
        }
    }
    (String::from_utf8_lossy(&stdout).into_owned(), status)
}

/// Wait until `done`, which the server reaches a moment after the client.
async fn eventually(done: impl Fn() -> bool) {
    for _ in 0..1000 {
        if done() {
            return;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    panic!("never happened");
}

#[tokio::test]
async fn an_authorized_key_attaches_and_bridges_an_exec_channel() {
    let authority = Arc::new(Authority::default());
    let (client, session, authenticated) =
        connect(&authority, Guest { dead: false }, AUTHORIZED_KEY).await;
    assert!(authenticated);

    // The Ed25519 key with the seed as its private key (machine §2).
    let host_key = Ed25519Keypair::from_seed(&HOST_KEY_SEED).public;
    let presented = client.host_key.lock().unwrap().clone().expect("a host key");
    assert_eq!(presented.key_data().ed25519(), Some(&host_key));

    let (stdout, status) = exec(&session).await;
    assert_eq!(stdout, "guest ran: /bin/sh -c echo hi\n");
    assert_eq!(status, Some(0));

    // Journaled under the key's fingerprint, the one the gateway gives for its
    // line, and detached at the close.
    let line = key(AUTHORIZED_KEY).public_key().to_openssh().expect("line");
    let fingerprint = key(AUTHORIZED_KEY)
        .public_key()
        .fingerprint(HashAlg::Sha256);
    assert_eq!(
        machine_gateway::fingerprint(&line).expect("fingerprint"),
        fingerprint.to_string()
    );
    assert_eq!(
        *authority.attached.lock().unwrap(),
        [format!("{fingerprint} (alice)")]
    );
    drop(session);
    eventually(|| *authority.detached.lock().unwrap() == [1]).await;
}

#[tokio::test]
async fn an_unauthorized_key_is_rejected() {
    let authority = Arc::new(Authority::default());
    let (client, _session, authenticated) =
        connect(&authority, Guest { dead: false }, UNAUTHORIZED_KEY).await;
    assert!(!authenticated);
    assert!(authority.attached.lock().unwrap().is_empty());
    assert_eq!(*client.disconnect.lock().unwrap(), None);
}

#[tokio::test]
async fn a_machine_that_cannot_be_reached_authorizes_nothing() {
    let authority = Arc::new(Authority {
        lost_after_the_handshake: true,
        ..Authority::default()
    });
    let (_client, _session, authenticated) =
        connect(&authority, Guest { dead: false }, AUTHORIZED_KEY).await;
    assert!(!authenticated);
    assert!(authority.attached.lock().unwrap().is_empty());
}

#[tokio::test]
async fn an_attach_refusal_reaches_the_client_as_the_disconnect_reason() {
    let refusal = "machine/dev-box: attach: machine is not provisioned";
    let authority = Arc::new(Authority {
        refusal: Some(refusal),
        ..Authority::default()
    });
    // The key is authorized, and the client is told so: one that is refused its
    // key stops reading before the reason comes.
    let (client, _session, authenticated) =
        connect(&authority, Guest { dead: false }, AUTHORIZED_KEY).await;
    assert!(authenticated);
    let told = || {
        client
            .disconnect
            .lock()
            .unwrap()
            .clone()
            .unwrap_or_default()
    };
    eventually(|| told().contains(refusal)).await;
}

#[tokio::test]
async fn a_guest_that_dies_without_a_status_closes_the_channel() {
    let authority = Arc::new(Authority::default());
    let (_client, session, authenticated) =
        connect(&authority, Guest { dead: true }, AUTHORIZED_KEY).await;
    assert!(authenticated);
    let (_stdout, status) = tokio::time::timeout(Duration::from_secs(10), exec(&session))
        .await
        .expect("the client is not left waiting");
    assert_eq!(status, Some(255));
}

#[tokio::test]
async fn a_session_reaches_its_guest_through_a_nodes_relay() {
    let authority = Arc::new(Authority::default());
    let relays = Relays::new(vec![node("the cluster's").await], "the cluster's");
    let (_client, session, authenticated) =
        connect(&authority, Relayed(relays), AUTHORIZED_KEY).await;
    assert!(authenticated);
    let (stdout, status) = exec(&session).await;
    assert_eq!(stdout, "guest ran: /bin/sh -c echo hi\n");
    assert_eq!(status, Some(0));

    // A gateway with another secret reaches no guest. Its client's channel
    // ends as a failed connection, and is never left waiting.
    let relays = Relays::new(vec![node("the cluster's").await], "another");
    let (_client, session, authenticated) =
        connect(&authority, Relayed(relays), AUTHORIZED_KEY).await;
    assert!(authenticated);
    let refused = tokio::time::timeout(Duration::from_secs(10), exec(&session)).await;
    let (stdout, status) = refused.expect("the client is not left waiting");
    assert_eq!((stdout.as_str(), status), ("", Some(255)));
}
