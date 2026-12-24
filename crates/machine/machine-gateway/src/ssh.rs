//! The `russh` handler behind [`serve_connection`]: public-key
//! authentication against the authority, the attachment, and the answer to each
//! channel request. What a channel then carries is [`crate::channel`]'s.

use std::collections::HashSet;
use std::sync::Arc;
use std::time::Duration;

use entity::EntityId;
use russh::Channel;
use russh::ChannelId;
use russh::Disconnect;
use russh::keys::PublicKey;
use russh::server::Auth;
use russh::server::Config;
use russh::server::Handler;
use russh::server::Msg;
use russh::server::Session;

use crate::ChannelBackend;
use crate::GatewayError;
use crate::MachineAuthority;
use crate::channel;
use crate::keys;

/// How long a client may be silent before the gateway asks whether it is still
/// there. Three questions without an answer end the connection. No shorter: a
/// client still at its key's passphrase takes the question for an error.
const KEEPALIVE: Duration = Duration::from_secs(120);

/// How long a connection may take to say it speaks SSH.
const GREETING_TIMEOUT: Duration = Duration::from_secs(30);

/// Serve one SSH connection to `machine` on `stream`, to its close, and
/// journal the detach on the way out.
pub async fn serve_connection<A, B, S>(
    stream: S,
    machine: EntityId,
    authority: Arc<A>,
    backend: Arc<B>,
) -> Result<(), GatewayError>
where
    A: MachineAuthority,
    B: ChannelBackend,
    S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin + Send + 'static,
{
    let host_key = keys::host_key(&authority.keys(&machine).await?.host_key_seed)?;
    let mut methods = russh::MethodSet::empty();
    methods.push(russh::MethodKind::PublicKey);
    let config = Arc::new(Config {
        methods,
        keys: vec![host_key],
        // An idle session is a session: a silent build is not cut.
        inactivity_timeout: None,
        keepalive_interval: Some(KEEPALIVE),
        keepalive_max: 3,
        ..Config::default()
    });
    // The session consumes the handler, so the attachment id comes back
    // through a shared slot.
    let attachment: Arc<std::sync::Mutex<Option<u64>>> = Arc::default();
    let handler = GatewayHandler {
        machine: machine.clone(),
        authority: Arc::clone(&authority),
        backend,
        attachment: Arc::clone(&attachment),
        principal: None,
        started: HashSet::new(),
    };
    let greeting = russh::server::run_stream(config, stream, handler);
    let session = tokio::time::timeout(GREETING_TIMEOUT, greeting)
        .await
        .map_err(|_| GatewayError("ssh handshake: the client said nothing".to_string()))?
        .map_err(|e| GatewayError(format!("ssh handshake: {e}")))?;
    let outcome = session.await;
    // Copied out first: a lock guard may not span the await.
    let id = *attachment.lock().expect("attachment lock");
    if let Some(id) = id {
        authority.detach(&machine, id).await;
    }
    outcome.map_err(|e| GatewayError(format!("ssh session: {e}")))?;
    Ok(())
}

struct GatewayHandler<A, B> {
    machine: EntityId,
    authority: Arc<A>,
    backend: Arc<B>,
    attachment: Arc<std::sync::Mutex<Option<u64>>>,
    /// Who the accepted key says the client is.
    principal: Option<String>,
    /// The open channels whose `shell`, `exec`, or `sftp` was accepted: a
    /// channel starts one process.
    started: HashSet<ChannelId>,
}

impl<A, B> GatewayHandler<A, B> {
    /// Answer a request to start `channel`. The channel's own task opens the
    /// guest, so a slow or missing one delays no other channel.
    fn start(&mut self, channel: ChannelId, session: &mut Session) -> Result<(), russh::Error> {
        match self.started.insert(channel) {
            true => session.channel_success(channel),
            false => session.channel_failure(channel),
        }
    }
}

impl<A: MachineAuthority, B: ChannelBackend> Handler for GatewayHandler<A, B> {
    type Error = russh::Error;

    async fn auth_publickey(
        &mut self,
        user: &str,
        public_key: &PublicKey,
    ) -> Result<Auth, Self::Error> {
        // `russh` has verified the signature; this checks membership (M4),
        // against the set as it is now. An unreachable machine authorizes
        // nothing.
        let keys = self.authority.keys(&self.machine).await;
        if !keys.is_ok_and(|keys| keys::is_authorized(public_key, &keys.authorized_keys)) {
            return Ok(Auth::reject());
        }
        self.principal = Some(keys::principal(user, public_key));
        Ok(Auth::Accept)
    }

    /// Attach before anything the client asks for is read. A refusal disconnects
    /// here and not as a failed authentication, which a client reports as
    /// "permission denied" without reading the reason that follows.
    async fn auth_succeeded(&mut self, session: &mut Session) -> Result<(), Self::Error> {
        let principal = self.principal.take().unwrap_or_default();
        match self.authority.attach(&self.machine, &principal).await {
            Ok(attachment) => {
                *self.attachment.lock().expect("attachment lock") = Some(attachment);
                Ok(())
            }
            Err(refusal) => {
                // In full, since a client can cut it short, and escaped, since
                // a failed boot's ends with what the guest printed.
                eprintln!("[gateway] {}", refusal.0.escape_debug());
                session.disconnect(Disconnect::ByApplication, &refusal.to_string(), "")
            }
        }
    }

    async fn channel_open_session(
        &mut self,
        channel: Channel<Msg>,
        reply: russh::server::ChannelOpenHandle,
        _session: &mut Session,
    ) -> Result<(), Self::Error> {
        reply.accept().await;
        let (machine, backend) = (self.machine.clone(), Arc::clone(&self.backend));
        tokio::spawn(channel::serve(channel, machine, backend));
        Ok(())
    }

    async fn channel_close(
        &mut self,
        channel: ChannelId,
        _session: &mut Session,
    ) -> Result<(), Self::Error> {
        self.started.remove(&channel);
        Ok(())
    }

    async fn pty_request(
        &mut self,
        channel: ChannelId,
        _term: &str,
        _col_width: u32,
        _row_height: u32,
        _pix_width: u32,
        _pix_height: u32,
        _modes: &[(russh::Pty, u32)],
        session: &mut Session,
    ) -> Result<(), Self::Error> {
        session.channel_success(channel)
    }

    async fn env_request(
        &mut self,
        channel: ChannelId,
        _variable_name: &str,
        _variable_value: &str,
        session: &mut Session,
    ) -> Result<(), Self::Error> {
        // Unfiltered: the key's holder can already run anything here.
        session.channel_success(channel)
    }

    async fn shell_request(
        &mut self,
        channel: ChannelId,
        session: &mut Session,
    ) -> Result<(), Self::Error> {
        self.start(channel, session)
    }

    async fn exec_request(
        &mut self,
        channel: ChannelId,
        _data: &[u8],
        session: &mut Session,
    ) -> Result<(), Self::Error> {
        self.start(channel, session)
    }

    async fn subsystem_request(
        &mut self,
        channel: ChannelId,
        name: &str,
        session: &mut Session,
    ) -> Result<(), Self::Error> {
        if name != channel::SFTP {
            return session.channel_failure(channel);
        }
        self.start(channel, session)
    }
}
