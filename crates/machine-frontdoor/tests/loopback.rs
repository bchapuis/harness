//! The front door end to end over a loopback: an in-process `russh` client
//! authenticates against a fake [`MachineAuthority`], and an exec channel
//! bridges to a fake guest agent through an in-memory [`ChannelBackend`]
//! (machine §5.1). Proves M4's auth decision (an authorized key attaches, an
//! unauthorized one is rejected), its attribution (the journaled principal is
//! the authenticating key's, not the client's word), the refusal a client is
//! told about (an authority's reason, distinct from a key rejection), and the
//! channel bridge (guest output and exit status reach the client). No VM, no
//! vsock, no SSH transport beyond a `tokio::io::duplex` pair.

use std::sync::Arc;
use std::sync::Mutex;

use entity::EntityName;
use machine_frontdoor::ChannelBackend;
use machine_frontdoor::ChannelKind;
use machine_frontdoor::Duplex;
use machine_frontdoor::FrontDoorError;
use machine_frontdoor::MachineAuthority;
use machine_frontdoor::host_key_from_seed;
use machine_frontdoor::serve_connection;
use machine_host::vsock::send_frame;
use machine_proto::Frame;
use russh::keys::PrivateKey;
use russh::keys::PrivateKeyWithHashAlg;
use russh::keys::PublicKey;

/// The authorized client key (its public half is the machine's one journaled
/// key); possession of this key attaches (M4).
const AUTHORIZED_KEY: &str = "\
-----BEGIN OPENSSH PRIVATE KEY-----
b3BlbnNzaC1rZXktdjEAAAAABG5vbmUAAAAEbm9uZQAAAAAAAAABAAAAMwAAAAtzc2gtZW
QyNTUxOQAAACBJM2WHRMLw0fKPGWP2mmVBRD3DTAcGK6jCtWL0yXqzaAAAAKAu8iAILvIg
CAAAAAtzc2gtZWQyNTUxOQAAACBJM2WHRMLw0fKPGWP2mmVBRD3DTAcGK6jCtWL0yXqzaA
AAAEAVrEEWPp1lhv6G3mtHwBtk0BlYyjvb7fRAfrxjWL6L4UkzZYdEwvDR8o8ZY/aaZUFE
PcNMBwYrqMK1YvTJerNoAAAAFm1hY2hpbmUtZnJvbnRkb29yLXRlc3QBAgMEBQYH
-----END OPENSSH PRIVATE KEY-----
";

/// The machine's journaled host-key material (machine §4): a raw 32-byte
/// ed25519 seed, expanded exactly as a real authority does.
const HOST_KEY_SEED: [u8; 32] = [7; 32];

/// A key the machine's policy does not authorize.
const UNAUTHORIZED_KEY: &str = "\
-----BEGIN OPENSSH PRIVATE KEY-----
b3BlbnNzaC1rZXktdjEAAAAABG5vbmUAAAAEbm9uZQAAAAAAAAABAAAAMwAAAAtzc2gtZW
QyNTUxOQAAACCTfV+36VnaeUenY9GYyqzbuxopHNufuQwx/lic05fqZAAAAJAZuAviGbgL
4gAAAAtzc2gtZWQyNTUxOQAAACCTfV+36VnaeUenY9GYyqzbuxopHNufuQwx/lic05fqZA
AAAEA9VtUelLgNyMIysLgL4Lvi83hTCyRjWcrPJELCgg9Q3pN9X7fpWdp5R6dj0ZjKrNu7
Gikc25+5DDH+WJzTl+pkAAAACXdyb25nLWtleQECAwQ=
-----END OPENSSH PRIVATE KEY-----
";

/// A fake authority: one journaled key, a fixed host key, an attachment
/// counter recording attach/detach so the test can assert the journal, and an
/// optional refusal every attach answers with (a door that does not lead the
/// machine).
struct FakeAuthority {
    authorized: PublicKey,
    host_key: PrivateKey,
    refusal: Option<String>,
    attaches: Mutex<Vec<String>>,
    detaches: Mutex<Vec<u64>>,
}

impl MachineAuthority for FakeAuthority {
    async fn host_key(&self, _machine: &EntityName) -> Result<PrivateKey, FrontDoorError> {
        Ok(self.host_key.clone())
    }

    async fn authorizes(&self, _machine: &EntityName, key: &PublicKey) -> bool {
        // Compare key material, not the whole `PublicKey`: the wire key
        // carries no comment, so a `==` including the comment would never
        // match. A real authority compares fingerprints against the journaled
        // set (M4).
        key.key_data() == self.authorized.key_data()
    }

    async fn attach(&self, _machine: &EntityName, principal: &str) -> Result<u64, FrontDoorError> {
        if let Some(refusal) = &self.refusal {
            return Err(FrontDoorError(refusal.clone()));
        }
        let mut attaches = self.attaches.lock().unwrap();
        attaches.push(principal.to_string());
        Ok(attaches.len() as u64)
    }

    async fn detach(&self, _machine: &EntityName, attachment: u64) {
        self.detaches.lock().unwrap().push(attachment);
    }
}

/// A fake backend: each channel is an in-memory duplex to a fake agent that
/// emits deterministic output for the channel kind, standing in for the guest
/// over vsock.
struct FakeBackend;

impl ChannelBackend for FakeBackend {
    async fn open(
        &self,
        _machine: &EntityName,
        kind: ChannelKind,
    ) -> std::io::Result<Box<dyn Duplex>> {
        let (front, agent) = tokio::io::duplex(64 * 1024);
        tokio::spawn(fake_agent(agent, kind));
        Ok(Box::new(front))
    }
}

/// A backend whose guest end vanishes the moment the channel opens: a killed
/// VM, a crashed agent, a severed vsock. It reports no exit status.
struct DeadBackend;

impl ChannelBackend for DeadBackend {
    async fn open(
        &self,
        _machine: &EntityName,
        _kind: ChannelKind,
    ) -> std::io::Result<Box<dyn Duplex>> {
        let (front, agent) = tokio::io::duplex(64 * 1024);
        drop(agent);
        Ok(Box::new(front))
    }
}

/// The fake guest agent: echo the command back as output, then exit 0.
async fn fake_agent(mut agent: tokio::io::DuplexStream, kind: ChannelKind) {
    let reply = match &kind {
        ChannelKind::Exec { argv, .. } | ChannelKind::Pty { argv, .. } => {
            format!("guest ran: {}\n", argv.join(" "))
        }
        ChannelKind::Sftp => "sftp\n".to_string(),
        // The front door never opens workspace-sync channels (they are the
        // machine entity's own, machine §6); an empty reply keeps the fake
        // total.
        ChannelKind::Sync | ChannelKind::WsPush | ChannelKind::WsPull => String::new(),
    };
    let _ = send_frame(&mut agent, &Frame::Data(reply.into_bytes()).encode()).await;
    let _ = send_frame(&mut agent, &Frame::ExitStatus(0).encode()).await;
}

fn authority() -> Arc<FakeAuthority> {
    let authorized = PrivateKey::from_openssh(AUTHORIZED_KEY)
        .expect("parse authorized key")
        .public_key()
        .clone();
    let host_key = host_key_from_seed(&HOST_KEY_SEED).expect("host key from seed");
    Arc::new(FakeAuthority {
        authorized,
        host_key,
        refusal: None,
        attaches: Mutex::new(Vec::new()),
        detaches: Mutex::new(Vec::new()),
    })
}

/// An authority that refuses every attach with `reason`, as a door that does
/// not lead the machine does.
fn refusing_authority(reason: &str) -> Arc<FakeAuthority> {
    let authority = Arc::into_inner(authority()).expect("sole owner");
    Arc::new(FakeAuthority {
        refusal: Some(reason.to_string()),
        ..authority
    })
}

/// The SHA-256 fingerprint the door journals for `key` (OpenSSH's own form).
fn fingerprint(key: &str) -> String {
    PrivateKey::from_openssh(key)
        .expect("parse key")
        .public_key()
        .fingerprint(russh::keys::HashAlg::Sha256)
        .to_string()
}

/// A client handler that pins the server's host key (proving the front door
/// presents the machine's journaled host key at KEX) and records the reason
/// of a disconnect the server sends.
struct Client {
    server_key: Arc<Mutex<Option<PublicKey>>>,
    disconnect: Arc<Mutex<Option<String>>>,
}

impl russh::client::Handler for Client {
    type Error = russh::Error;

    async fn check_server_key(&mut self, key: &PublicKey) -> Result<bool, Self::Error> {
        *self.server_key.lock().unwrap() = Some(key.clone());
        Ok(true)
    }

    async fn disconnected(
        &mut self,
        reason: russh::client::DisconnectReason<Self::Error>,
    ) -> Result<(), Self::Error> {
        match reason {
            russh::client::DisconnectReason::ReceivedDisconnect(info) => {
                *self.disconnect.lock().unwrap() = Some(info.message);
                Ok(())
            }
            russh::client::DisconnectReason::Error(e) => Err(e),
        }
    }
}

/// Connect over `client_side` and attempt `publickey` authentication as `user`
/// with `key`. Returns the client handle (for a caller that goes on to open a
/// channel), whether authentication succeeded, the host key the server
/// presented, and the slot a server-sent disconnect reason lands in.
async fn connect_and_authenticate(
    client_side: tokio::io::DuplexStream,
    user: &str,
    key: PrivateKey,
) -> (
    russh::client::Handle<Client>,
    bool,
    Option<PublicKey>,
    Arc<Mutex<Option<String>>>,
) {
    let server_key = Arc::new(Mutex::new(None));
    let disconnect = Arc::new(Mutex::new(None));
    let config = Arc::new(russh::client::Config::default());
    let mut handle = russh::client::connect_stream(
        config,
        client_side,
        Client {
            server_key: Arc::clone(&server_key),
            disconnect: Arc::clone(&disconnect),
        },
    )
    .await
    .expect("client handshake");

    let auth = handle
        .authenticate_publickey(user, PrivateKeyWithHashAlg::new(Arc::new(key), None))
        .await
        .expect("auth call");
    let host_key = server_key.lock().unwrap().clone();
    (handle, auth.success(), host_key, disconnect)
}

/// Drive one client session: connect over `client_side`, authenticate with
/// `key`, and (if authenticated) exec a command, returning the auth result,
/// the collected stdout, and the exit status.
async fn run_client(
    client_side: tokio::io::DuplexStream,
    key: PrivateKey,
) -> (bool, String, Option<u32>, Option<PublicKey>) {
    let (handle, authed, host_key, _) = connect_and_authenticate(client_side, "alice", key).await;
    if !authed {
        return (false, String::new(), None, host_key);
    }

    let mut channel = handle.channel_open_session().await.expect("open session");
    channel.exec(true, "echo hi").await.expect("exec");
    let mut stdout = Vec::new();
    let mut exit = None;
    loop {
        match channel.wait().await {
            Some(russh::ChannelMsg::Data { data }) => stdout.extend_from_slice(&data),
            Some(russh::ChannelMsg::ExitStatus { exit_status }) => exit = Some(exit_status),
            Some(russh::ChannelMsg::Eof) | Some(russh::ChannelMsg::Close) | None => break,
            _ => {}
        }
    }
    (
        true,
        String::from_utf8_lossy(&stdout).into_owned(),
        exit,
        host_key,
    )
}

#[tokio::test]
async fn an_authorized_key_attaches_and_bridges_an_exec_channel() {
    let authority = authority();
    let machine = EntityName::new("machine", "dev-box");
    let (client_side, server_side) = tokio::io::duplex(64 * 1024);

    let server = tokio::spawn(serve_connection(
        server_side,
        machine,
        Arc::clone(&authority),
        Arc::new(FakeBackend),
    ));

    let key = PrivateKey::from_openssh(AUTHORIZED_KEY).expect("client key");
    let (authed, stdout, exit, host_key) = run_client(client_side, key).await;

    assert!(authed, "the authorized key must attach (M4)");
    assert_eq!(exit, Some(0), "the guest exit status must reach the client");
    assert!(
        stdout.contains("guest ran: /bin/sh -c echo hi"),
        "the guest output must bridge to the client, got {stdout:?}"
    );
    // The presented host key is the seed-expanded machine identity: the same
    // journaled 32 bytes always yield this key, so the client's `known_hosts`
    // pin survives hibernation, migration, and failover (machine §5.1).
    let presented = host_key.expect("the front door must present a host key at KEX");
    assert_eq!(
        presented.key_data(),
        host_key_from_seed(&HOST_KEY_SEED)
            .expect("host key from seed")
            .public_key()
            .key_data(),
        "the presented host key must be the machine's seed-expanded identity"
    );

    // The attachment was journaled with its principal, and detach fired on
    // close (M4).
    let _ = server.await;
    assert_eq!(
        &*authority.attaches.lock().unwrap(),
        &[format!("{} (alice)", fingerprint(AUTHORIZED_KEY))],
        "the principal is the authenticating key's fingerprint, the user name beside it"
    );
    assert_eq!(
        authority.detaches.lock().unwrap().len(),
        1,
        "detach on close"
    );
}

/// A guest that dies without reporting must not leave the client waiting. The
/// exit status is the guest's to send, so when the guest is gone the door owes
/// the client the close: otherwise an exec whose agent vanished hangs until
/// some unrelated timeout severs the connection.
#[tokio::test]
async fn a_guest_that_dies_without_a_status_closes_the_channel() {
    let authority = authority();
    let machine = EntityName::new("machine", "dev-box");
    let (client_side, server_side) = tokio::io::duplex(64 * 1024);

    let server = tokio::spawn(serve_connection(
        server_side,
        machine,
        Arc::clone(&authority),
        Arc::new(DeadBackend),
    ));

    let key = PrivateKey::from_openssh(AUTHORIZED_KEY).expect("client key");
    let (authed, _stdout, exit, _host_key) = tokio::time::timeout(
        std::time::Duration::from_secs(10),
        run_client(client_side, key),
    )
    .await
    .expect("the client must not be left waiting on a guest that will never report");

    assert!(
        authed,
        "the key is authorized: the guest's death is not an auth failure"
    );
    assert_eq!(
        exit,
        Some(255),
        "a severed guest must reach the client as SSH's connection-failed status"
    );
    let _ = server.await;
}

#[tokio::test]
async fn an_unauthorized_key_is_rejected() {
    let authority = authority();
    let machine = EntityName::new("machine", "dev-box");
    let (client_side, server_side) = tokio::io::duplex(64 * 1024);

    let server = tokio::spawn(serve_connection(
        server_side,
        machine,
        Arc::clone(&authority),
        Arc::new(FakeBackend),
    ));

    let key = PrivateKey::from_openssh(UNAUTHORIZED_KEY).expect("client key");
    let (authed, _, _, _) = run_client(client_side, key).await;

    assert!(
        !authed,
        "a key the policy does not authorize must be rejected (M4)"
    );
    let _ = server.await;
    assert!(
        authority.attaches.lock().unwrap().is_empty(),
        "a rejected key never attaches"
    );
}

/// The journaled principal comes from the key that authenticated, never from
/// the client's word alone: a client that calls itself `root` (or another
/// user's name) is still journaled under the fingerprint of the key it proved
/// it holds, so "who reached this machine" is answerable from the journal
/// (M4).
#[tokio::test]
async fn the_journaled_principal_derives_from_the_authenticating_key() {
    let authority = authority();
    let machine = EntityName::new("machine", "dev-box");
    let (client_side, server_side) = tokio::io::duplex(64 * 1024);

    let server = tokio::spawn(serve_connection(
        server_side,
        machine,
        Arc::clone(&authority),
        Arc::new(FakeBackend),
    ));

    let key = PrivateKey::from_openssh(AUTHORIZED_KEY).expect("client key");
    let (handle, authed, _, _) = connect_and_authenticate(client_side, "root", key).await;
    assert!(
        authed,
        "the authorized key attaches whatever name it asserts"
    );
    drop(handle);
    let _ = server.await;

    let attaches = authority.attaches.lock().unwrap().clone();
    assert_eq!(attaches.len(), 1, "one attachment journaled");
    assert!(
        attaches[0].starts_with(&fingerprint(AUTHORIZED_KEY)),
        "the principal must lead with the authenticating key's fingerprint, got {:?}",
        attaches[0]
    );
    assert!(
        !attaches[0].starts_with("root"),
        "the client-asserted name must not stand in for the key"
    );
}

/// An authorized key refused for a reason the authority gives (this node does
/// not lead the machine) is told that reason, as the SSH disconnect message,
/// and nothing is journaled. A key the policy does not authorize gets the plain
/// `publickey` failure and no reason, so the two refusals stay distinct.
#[tokio::test]
async fn an_attach_refusal_reaches_the_client_as_the_disconnect_reason() {
    let reason = "machine/dev-box: led by node 2; reconnect to that node's door";
    let refusing = refusing_authority(reason);
    let machine = EntityName::new("machine", "dev-box");
    let (client_side, server_side) = tokio::io::duplex(64 * 1024);

    let server = tokio::spawn(serve_connection(
        server_side,
        machine.clone(),
        Arc::clone(&refusing),
        Arc::new(FakeBackend),
    ));

    let key = PrivateKey::from_openssh(AUTHORIZED_KEY).expect("client key");
    let (handle, authed, _, disconnect) = connect_and_authenticate(client_side, "alice", key).await;
    assert!(!authed, "a refused attach must not authenticate");
    // The disconnect follows the rejection; the client session ends on it.
    let _ = tokio::time::timeout(std::time::Duration::from_secs(10), handle)
        .await
        .expect("the refusing door must end the connection, not leave it open");
    let told = disconnect.lock().unwrap().clone();
    assert!(
        told.as_deref().is_some_and(|m| m.contains(reason)),
        "the client must be told the authority's reason, got {told:?}"
    );
    let _ = server.await;
    assert!(
        refusing.attaches.lock().unwrap().is_empty(),
        "a refused attach journals nothing"
    );

    // The key refusal, for contrast: rejected, and no reason sent.
    let (client_side, server_side) = tokio::io::duplex(64 * 1024);
    let _server = tokio::spawn(serve_connection(
        server_side,
        machine,
        authority(),
        Arc::new(FakeBackend),
    ));
    let key = PrivateKey::from_openssh(UNAUTHORIZED_KEY).expect("client key");
    let (_handle, authed, _, disconnect) =
        connect_and_authenticate(client_side, "alice", key).await;
    assert!(!authed, "an unauthorized key is rejected");
    assert!(
        disconnect.lock().unwrap().is_none(),
        "a key refusal carries no authority reason"
    );
}
