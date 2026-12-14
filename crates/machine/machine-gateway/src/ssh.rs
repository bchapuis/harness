//! The `russh` handler behind [`serve_connection`]: public-key
//! authentication against the authority, then one reader and one writer task
//! per channel, translating SSH callbacks to `machine_proto` frames and back.

use std::collections::HashMap;
use std::sync::Arc;

use entity::EntityId;
use russh::Channel;
use russh::ChannelId;
use russh::Disconnect;
use russh::Sig;
use russh::keys::PublicKey;
use russh::server::Auth;
use russh::server::Config;
use russh::server::Handler;
use russh::server::Msg;
use russh::server::Session;
use tokio::sync::mpsc;
use tokio::sync::oneshot;

use machine_proto::Frame;
use machine_proto::aio;

use crate::ChannelBackend;
use crate::ChannelRequest;
use crate::GatewayError;
use crate::MachineAuthority;
use crate::keys;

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
        ..Config::default()
    });
    // `run_stream` consumes the handler, so the attachment id comes back
    // through a shared slot, and the session's handle, which exists only
    // once `run_stream` returns, goes in through a `oneshot`.
    let attachment: Arc<std::sync::Mutex<Option<u64>>> = Arc::default();
    let (session_tx, session_rx) = oneshot::channel();
    let handler = GatewayHandler {
        machine: machine.clone(),
        authority: Arc::clone(&authority),
        backend,
        attachment: Arc::clone(&attachment),
        session: Some(session_rx),
        pty: None,
        env: Vec::new(),
        channels: HashMap::new(),
    };
    let session = russh::server::run_stream(config, stream, handler)
        .await
        .map_err(|e| GatewayError(format!("ssh handshake: {e}")))?;
    let _ = session_tx.send(session.handle());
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
    /// The session's handle, taken by a refused attach to disconnect.
    session: Option<oneshot::Receiver<russh::server::Handle>>,
    /// A `pty-req`'s terminal, columns, and rows, for the request after it.
    pty: Option<(String, u16, u16)>,
    /// The `env` requests so far, for the `exec` after them.
    env: Vec<(String, String)>,
    /// Each live channel's queue of frames for the guest.
    channels: HashMap<ChannelId, mpsc::Sender<Frame>>,
}

impl<A: MachineAuthority, B: ChannelBackend> GatewayHandler<A, B> {
    /// Open a backend channel of `kind` and bridge `channel` to it.
    async fn start_channel(
        &mut self,
        channel: ChannelId,
        kind: ChannelRequest,
        session: &mut Session,
    ) -> Result<(), russh::Error> {
        let stream =
            self.backend.open(&self.machine, kind).await.map_err(|e| {
                russh::Error::from(std::io::Error::other(format!("open channel: {e}")))
            })?;
        let (mut reader, mut writer) = tokio::io::split(stream);

        let (tx, mut rx) = mpsc::channel::<Frame>(256);
        tokio::spawn(async move {
            while let Some(frame) = rx.recv().await {
                if aio::send(&mut writer, &frame).await.is_err() {
                    break;
                }
            }
        });

        let handle = session.handle();
        tokio::spawn(async move {
            loop {
                match aio::recv(&mut reader).await {
                    Ok(Frame::Data(bytes)) => {
                        let sent = handle.data(channel, bytes::Bytes::from(bytes)).await;
                        if sent.is_err() {
                            break;
                        }
                    }
                    Ok(Frame::Stderr(bytes)) => {
                        let _ = handle
                            .extended_data(channel, 1, bytes::Bytes::from(bytes))
                            .await;
                    }
                    Ok(Frame::ExitStatus(code)) => {
                        let _ = handle.exit_status_request(channel, code as u32).await;
                        let _ = handle.close(channel).await;
                        break;
                    }
                    Ok(_) => {}
                    Err(_) => {
                        // The guest went away without an exit status, and
                        // the client is waiting for one: 255 is what SSH
                        // reports for a connection that failed.
                        let _ = handle.exit_status_request(channel, 255).await;
                        let _ = handle.close(channel).await;
                        break;
                    }
                }
            }
        });

        self.channels.insert(channel, tx);
        session.channel_success(channel)?;
        Ok(())
    }

    /// What a `shell` or `exec` request opens: a terminal if one was
    /// requested, piped stdio otherwise.
    fn channel_kind(&mut self, argv: Vec<String>) -> ChannelRequest {
        match self.pty.take() {
            Some((term, cols, rows)) => ChannelRequest::Pty {
                term,
                cols,
                rows,
                argv,
            },
            None => ChannelRequest::Exec {
                argv,
                env: std::mem::take(&mut self.env),
            },
        }
    }

    async fn push(&self, channel: ChannelId, frame: Frame) {
        if let Some(tx) = self.channels.get(&channel) {
            let _ = tx.send(frame).await;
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
        let principal = keys::principal(user, public_key);
        match self.authority.attach(&self.machine, &principal).await {
            Ok(attachment) => {
                *self.attachment.lock().expect("attachment lock") = Some(attachment);
                Ok(Auth::Accept)
            }
            Err(refusal) => {
                // The key is authorized, so a bare rejection would mislead:
                // disconnect with the authority's reason. Spawned, because
                // the session sends the disconnect from the loop that is
                // awaiting this callback.
                if let Some(session) = self.session.take() {
                    tokio::spawn(async move {
                        if let Ok(handle) = session.await {
                            let _ = handle
                                .disconnect(
                                    Disconnect::ByApplication,
                                    refusal.to_string(),
                                    String::new(),
                                )
                                .await;
                        }
                    });
                }
                Ok(Auth::reject())
            }
        }
    }

    async fn channel_open_session(
        &mut self,
        _channel: Channel<Msg>,
        reply: russh::server::ChannelOpenHandle,
        _session: &mut Session,
    ) -> Result<(), Self::Error> {
        reply.accept().await;
        Ok(())
    }

    async fn pty_request(
        &mut self,
        channel: ChannelId,
        term: &str,
        col_width: u32,
        row_height: u32,
        _pix_width: u32,
        _pix_height: u32,
        _modes: &[(russh::Pty, u32)],
        session: &mut Session,
    ) -> Result<(), Self::Error> {
        self.pty = Some((term.to_string(), col_width as u16, row_height as u16));
        let _ = session.channel_success(channel);
        Ok(())
    }

    async fn env_request(
        &mut self,
        channel: ChannelId,
        variable_name: &str,
        variable_value: &str,
        session: &mut Session,
    ) -> Result<(), Self::Error> {
        // Unfiltered: the key's holder can already run anything here.
        self.env
            .push((variable_name.to_string(), variable_value.to_string()));
        let _ = session.channel_success(channel);
        Ok(())
    }

    async fn shell_request(
        &mut self,
        channel: ChannelId,
        session: &mut Session,
    ) -> Result<(), Self::Error> {
        let kind = self.channel_kind(vec![]);
        self.start_channel(channel, kind, session).await
    }

    async fn exec_request(
        &mut self,
        channel: ChannelId,
        data: &[u8],
        session: &mut Session,
    ) -> Result<(), Self::Error> {
        let command = String::from_utf8_lossy(data).into_owned();
        let kind = self.channel_kind(vec!["/bin/sh".into(), "-c".into(), command]);
        self.start_channel(channel, kind, session).await
    }

    async fn subsystem_request(
        &mut self,
        channel: ChannelId,
        name: &str,
        session: &mut Session,
    ) -> Result<(), Self::Error> {
        if name != "sftp" {
            let _ = session.channel_failure(channel);
            return Ok(());
        }
        self.start_channel(channel, ChannelRequest::Sftp, session)
            .await
    }

    async fn data(
        &mut self,
        channel: ChannelId,
        data: &[u8],
        _session: &mut Session,
    ) -> Result<(), Self::Error> {
        self.push(channel, Frame::Data(data.to_vec())).await;
        Ok(())
    }

    async fn window_change_request(
        &mut self,
        channel: ChannelId,
        col_width: u32,
        row_height: u32,
        _pix_width: u32,
        _pix_height: u32,
        _session: &mut Session,
    ) -> Result<(), Self::Error> {
        self.push(
            channel,
            Frame::WindowChange {
                cols: col_width as u16,
                rows: row_height as u16,
            },
        )
        .await;
        Ok(())
    }

    async fn channel_eof(
        &mut self,
        channel: ChannelId,
        _session: &mut Session,
    ) -> Result<(), Self::Error> {
        // Without it `echo x | ssh m wc -c` never finishes.
        self.push(channel, Frame::Eof).await;
        Ok(())
    }

    async fn signal(
        &mut self,
        channel: ChannelId,
        signal: Sig,
        _session: &mut Session,
    ) -> Result<(), Self::Error> {
        let name = match signal {
            Sig::TERM => "TERM",
            Sig::INT => "INT",
            Sig::HUP => "HUP",
            Sig::KILL => "KILL",
            Sig::QUIT => "QUIT",
            _ => return Ok(()),
        };
        self.push(channel, Frame::Signal(name.to_string())).await;
        Ok(())
    }
}
