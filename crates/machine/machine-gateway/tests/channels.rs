//! How a channel ends and what it may hold (machine-gateway §4): a `russh`
//! client against a guest each test scripts, on a paused clock, so that a test
//! of a two-minute bound takes no time.

use std::sync::Arc;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;
use std::time::Duration;

use entity::EntityId;
use machine_gateway::ChannelBackend;
use machine_gateway::ChannelRequest;
use machine_gateway::Duplex;
use machine_gateway::GatewayError;
use machine_gateway::GatewayKeys;
use machine_gateway::MachineAuthority;
use machine_gateway::serve_connection;
use machine_proto::Frame;
use machine_proto::aio;
use russh::ChannelMsg;
use russh::client::Config;
use russh::keys::PrivateKey;
use russh::keys::PrivateKeyWithHashAlg;
use russh::keys::PublicKey;
use russh::keys::ssh_key::private::Ed25519Keypair;
use tokio::io::DuplexStream;
use tokio::sync::mpsc;

fn client_key() -> PrivateKey {
    PrivateKey::from(Ed25519Keypair::from_seed(&[3; 32]))
}

/// Authorizes [`client_key`], and counts the attachments that ended.
#[derive(Default)]
struct Authority {
    detached: AtomicUsize,
}

impl MachineAuthority for Authority {
    async fn keys(&self, _machine: &EntityId) -> Result<GatewayKeys, GatewayError> {
        let line = client_key().public_key().to_openssh();
        Ok(GatewayKeys {
            host_key_seed: vec![7; 32],
            authorized_keys: vec![line.expect("a public key line")],
        })
    }

    async fn attach(&self, _machine: &EntityId, _principal: &str) -> Result<u64, GatewayError> {
        Ok(1)
    }

    async fn detach(&self, _machine: &EntityId, _attachment: u64) {
        self.detached.fetch_add(1, Ordering::SeqCst);
    }
}

/// Hands each channel it opens to the test, which plays the guest. An `exec`
/// of `unreachable` fails to open.
struct Guests(mpsc::UnboundedSender<(ChannelRequest, DuplexStream)>);

impl ChannelBackend for Guests {
    async fn open(
        &self,
        _machine: &EntityId,
        kind: ChannelRequest,
    ) -> std::io::Result<Box<dyn Duplex>> {
        if matches!(&kind, ChannelRequest::Exec { argv, .. } if argv[2] == "unreachable") {
            return Err(std::io::Error::other("no node runs it now"));
        }
        let (gateway, guest) = tokio::io::duplex(64 * 1024);
        self.0.send((kind, guest)).expect("the test holds the rig");
        Ok(Box::new(gateway))
    }
}

/// A client that takes any host key.
struct Client;

impl russh::client::Handler for Client {
    type Error = russh::Error;

    async fn check_server_key(&mut self, _key: &PublicKey) -> Result<bool, Self::Error> {
        Ok(true)
    }
}

struct Rig {
    authority: Arc<Authority>,
    session: russh::client::Handle<Client>,
    guests: mpsc::UnboundedReceiver<(ChannelRequest, DuplexStream)>,
}

impl Rig {
    async fn new(config: Config) -> Rig {
        let authority = Arc::new(Authority::default());
        let (opened, guests) = mpsc::unbounded_channel();
        let (client_side, server_side) = tokio::io::duplex(64 * 1024);
        tokio::spawn(serve_connection(
            server_side,
            EntityId::new("machine.Machine", "dev-box"),
            Arc::clone(&authority),
            Arc::new(Guests(opened)),
        ));
        let mut session = russh::client::connect_stream(Arc::new(config), client_side, Client)
            .await
            .expect("handshake");
        let key = PrivateKeyWithHashAlg::new(Arc::new(client_key()), None);
        let auth = session.authenticate_publickey("alice", key).await;
        assert!(auth.expect("auth").success());
        Rig {
            authority,
            session,
            guests,
        }
    }

    async fn channel(&self) -> russh::Channel<russh::client::Msg> {
        self.session.channel_open_session().await.expect("session")
    }

    /// Run `command`: the client's channel, and the guest's end.
    async fn exec(&mut self, command: &str) -> (russh::Channel<russh::client::Msg>, DuplexStream) {
        let channel = self.channel().await;
        channel.exec(true, command).await.expect("exec");
        let (_, guest) = self.guests.recv().await.expect("a channel to the guest");
        (channel, guest)
    }

    async fn detached(&self) {
        within("the detach", async {
            while self.authority.detached.load(Ordering::SeqCst) == 0 {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await;
    }
}

/// Fail a wait that would never end, after ten minutes of the paused clock.
async fn within<T>(what: &str, wait: impl Future<Output = T>) -> T {
    let limit = Duration::from_secs(600);
    let waited = tokio::time::timeout(limit, wait).await;
    waited.unwrap_or_else(|_| panic!("{what} never happened"))
}

/// Everything the guest is sent, to the end of its stream.
async fn heard(guest: &mut DuplexStream) -> Vec<Frame> {
    let mut heard = Vec::new();
    while let Ok(frame) = aio::recv(guest).await {
        heard.push(frame);
    }
    heard
}

/// What the client is sent, to the channel's end: output, error output, and
/// exit status.
async fn told(channel: &mut russh::Channel<russh::client::Msg>) -> (String, String, Option<u32>) {
    let (mut out, mut err, mut status) = (Vec::new(), Vec::new(), None);
    while let Some(msg) = channel.wait().await {
        match msg {
            ChannelMsg::Data { data } => out.extend_from_slice(&data),
            ChannelMsg::ExtendedData { data, .. } => err.extend_from_slice(&data),
            ChannelMsg::ExitStatus { exit_status } => status = Some(exit_status),
            _ => {}
        }
    }
    let text = |bytes: Vec<u8>| String::from_utf8(bytes).expect("UTF-8");
    (text(out), text(err), status)
}

fn hang_up() -> Frame {
    Frame::Signal("HUP".to_string())
}

#[tokio::test(start_paused = true)]
async fn output_waits_in_the_guest_when_the_client_grants_no_window() {
    let mut rig = Rig::new(Config {
        // One byte, which `russh` spends and never renews.
        window_size: 1,
        ..Config::default()
    })
    .await;
    let (mut channel, mut guest) = rig.exec("yes").await;
    // The client's program reads, so only the window holds the output back.
    tokio::spawn(async move { while channel.wait().await.is_some() {} });

    let sent = Arc::new(AtomicUsize::new(0));
    let counted = Arc::clone(&sent);
    tokio::spawn(async move {
        let frame = Frame::Data(vec![b'y'; 32 * 1024]);
        // 64 MiB.
        for _ in 0..2048 {
            if aio::send(&mut guest, &frame).await.is_err() {
                break;
            }
            counted.fetch_add(32 * 1024, Ordering::SeqCst);
        }
    });
    tokio::time::sleep(Duration::from_secs(5)).await;
    let sent = sent.load(Ordering::SeqCst);
    assert!(sent < 1024 * 1024, "the gateway holds {sent} bytes");
}

#[tokio::test(start_paused = true)]
async fn a_guest_that_reads_nothing_costs_its_channel_and_not_the_connection() {
    let mut rig = Rig::new(Config::default()).await;
    let (mut stuck, guest) = rig.exec("sleep 9999").await;
    let mut writer = stuck.make_writer();
    tokio::spawn(async move {
        let input = vec![0u8; 64 * 1024 * 1024];
        let _ = tokio::io::AsyncWriteExt::write_all(&mut writer, &input).await;
    });

    let (_, err, status) = within("the stuck channel's end", told(&mut stuck)).await;
    assert_eq!(status, Some(255));
    assert!(err.contains("reads no input"), "{err:?}");
    drop(guest);

    // The connection serves its other channels.
    let (mut other, mut guest) = within("another channel", rig.exec("echo hi")).await;
    aio::send(&mut guest, &Frame::ExitStatus(0))
        .await
        .expect("send");
    let (_, _, status) = within("its end", told(&mut other)).await;
    assert_eq!(status, Some(0));
}

#[tokio::test(start_paused = true)]
async fn a_client_that_leaves_a_guest_with_a_full_queue_is_detached() {
    let mut rig = Rig::new(Config::default()).await;
    let (stuck, _guest) = rig.exec("sleep 9999").await;
    let sending = tokio::spawn(async move {
        let input = vec![0u8; 64 * 1024 * 1024];
        let _ = stuck.data(&input[..]).await;
    });
    tokio::time::sleep(Duration::from_secs(5)).await;
    sending.abort();
    let authority = Arc::clone(&rig.authority);
    drop(rig.session);
    within("the detach", async {
        while authority.detached.load(Ordering::SeqCst) == 0 {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await;
}

#[tokio::test(start_paused = true)]
async fn a_channel_the_client_closes_is_hung_up_on() {
    let mut rig = Rig::new(Config::default()).await;
    let (channel, mut guest) = rig.exec("sleep 9999").await;
    channel.close().await.expect("close");
    let frames = within("the guest's hang-up", heard(&mut guest)).await;
    assert_eq!(frames, [hang_up()]);
    assert_eq!(rig.authority.detached.load(Ordering::SeqCst), 0);
}

#[tokio::test(start_paused = true)]
async fn a_connection_that_ends_hangs_up_on_a_silent_guest() {
    let mut rig = Rig::new(Config::default()).await;
    let (_channel, mut guest) = rig.exec("sleep 9999").await;
    rig.session
        .disconnect(russh::Disconnect::ByApplication, "", "")
        .await
        .expect("disconnect");
    let frames = within("the guest's hang-up", heard(&mut guest)).await;
    assert_eq!(frames, [hang_up()]);
    rig.detached().await;
}

#[tokio::test(start_paused = true)]
async fn a_channel_that_cannot_open_says_why_and_costs_no_other() {
    let mut rig = Rig::new(Config::default()).await;
    let (mut live, mut guest) = rig.exec("cat").await;

    let mut failed = rig.channel().await;
    failed.exec(true, "unreachable").await.expect("exec");
    let (_, err, status) = within("the failed channel's end", told(&mut failed)).await;
    assert_eq!(status, Some(255));
    assert!(err.contains("no node runs it now"), "{err:?}");

    aio::send(&mut guest, &Frame::Data(b"still here".to_vec()))
        .await
        .expect("send");
    aio::send(&mut guest, &Frame::ExitStatus(0))
        .await
        .expect("send");
    let (out, _, status) = within("the live channel's end", told(&mut live)).await;
    assert_eq!((out.as_str(), status), ("still here", Some(0)));
}

#[tokio::test(start_paused = true)]
async fn an_idle_session_stays_open() {
    let mut rig = Rig::new(Config::default()).await;
    let (mut channel, mut guest) = rig.exec("make").await;
    tokio::time::sleep(Duration::from_secs(3600)).await;
    aio::send(&mut guest, &Frame::ExitStatus(0))
        .await
        .expect("send");
    let (_, _, status) = within("the exit status", told(&mut channel)).await;
    assert_eq!(status, Some(0));
}

#[tokio::test(start_paused = true)]
async fn a_terminal_and_an_environment_belong_to_their_own_channel() {
    let mut rig = Rig::new(Config::default()).await;
    let (shell, exec) = (rig.channel().await, rig.channel().await);
    shell.set_env(true, "LANG", "C").await.expect("env");
    shell
        .request_pty(true, "xterm", 80, 24, 0, 0, &[])
        .await
        .expect("pty");
    exec.set_env(true, "COLOR", "never").await.expect("env");
    exec.exec(true, "ls").await.expect("exec");
    let (kind, _exec_guest) = rig.guests.recv().await.expect("the exec's channel");
    let argv = ["/bin/sh", "-c", "ls"].map(String::from).to_vec();
    let env = vec![("COLOR".to_string(), "never".to_string())];
    assert_eq!(kind, ChannelRequest::Exec { argv, env });

    shell.request_shell(true).await.expect("shell");
    let (kind, _shell_guest) = rig.guests.recv().await.expect("the shell's channel");
    let pty = ChannelRequest::Pty {
        term: "xterm".to_string(),
        cols: 80,
        rows: 24,
        argv: vec![],
    };
    assert_eq!(kind, pty);
}

#[tokio::test(start_paused = true)]
async fn only_sftp_is_served_as_a_subsystem_and_one_request_starts_a_channel() {
    let mut rig = Rig::new(Config::default()).await;
    let mut channel = rig.channel().await;
    for (name, served) in [("netconf", false), ("sftp", true), ("sftp", false)] {
        channel
            .request_subsystem(true, name)
            .await
            .expect("request");
        let answered = loop {
            match within("an answer", channel.wait()).await.expect("open") {
                ChannelMsg::Success => break true,
                ChannelMsg::Failure => break false,
                _ => {}
            }
        };
        assert_eq!(answered, served, "{name}");
    }
    let (kind, mut guest) = rig.guests.recv().await.expect("a channel");
    assert_eq!(kind, ChannelRequest::Sftp);

    // Everything else the client may send reaches the guest, in order.
    channel.data(&b"in"[..]).await.expect("data");
    channel.window_change(100, 40, 0, 0).await.expect("resize");
    channel.signal(russh::Sig::INT).await.expect("signal");
    channel.eof().await.expect("eof");
    let expected = [
        Frame::Data(b"in".to_vec()),
        Frame::WindowChange {
            cols: 100,
            rows: 40,
        },
        Frame::Signal("INT".to_string()),
        Frame::Eof,
    ];
    for frame in expected {
        let heard = within("a frame", aio::recv(&mut guest)).await;
        assert_eq!(heard.expect("recv"), frame);
    }
}
