//! One SSH channel from its open to its close: what the client asks to run,
//! then `machine_proto` frames to and from the guest.
//!
//! A channel is a task of its own. The connection's loop hands it the client's
//! messages through a short queue and waits when that queue is full, so what
//! this task does not take holds back the whole connection. `russh` grants the
//! client more window as soon as data arrives, whether or not the guest reads
//! it, so that wait is the only bound on input, and [`STALL`] bounds the wait.

use std::io::ErrorKind;
use std::sync::Arc;
use std::time::Duration;

use entity::EntityId;
use machine_proto::Frame;
use machine_proto::aio;
use russh::Channel;
use russh::ChannelMsg;
use russh::ChannelReadHalf;
use russh::ChannelWriteHalf;
use russh::Sig;
use russh::server::Msg;
use tokio::io::AsyncRead;
use tokio::io::AsyncWrite;
use tokio::sync::mpsc;

use crate::ChannelBackend;
use crate::ChannelRequest;
use crate::Duplex;

/// The one subsystem served.
pub(crate) const SFTP: &str = "sftp";

/// The frames held for a guest that is slow to read, each at most the 32 KiB of
/// an SSH packet.
const QUEUE: usize = 64;

/// How long a guest may read nothing while its queue is full.
const STALL: Duration = Duration::from_secs(120);

/// How long the last words wait: a hang-up for the guest to read it, a reason
/// for the client to make room for it.
const FAREWELL: Duration = Duration::from_secs(5);

/// How a channel ended.
enum End {
    /// The guest's process ended with this status.
    Exited(i32),
    /// The client closed the channel, or its connection ended.
    Closed,
    /// The guest is out of reach, for this reason.
    Failed(String),
}

/// Serve `channel` to its end.
pub(crate) async fn serve<B: ChannelBackend>(
    channel: Channel<Msg>,
    machine: EntityId,
    backend: Arc<B>,
) {
    let (mut from_client, to_client) = channel.split();
    let Some(kind) = requested(&mut from_client).await else {
        return;
    };
    let end = match backend.open(&machine, kind).await {
        Ok(guest) => bridge(from_client, &to_client, guest).await,
        Err(e) => End::Failed(e.to_string()),
    };
    let status = match end {
        End::Closed => return,
        End::Exited(status) => status as u32,
        End::Failed(reason) => {
            let reason = format!("machine-gateway: {reason}\r\n");
            let told = to_client.extended_data_bytes(1, reason);
            let _ = tokio::time::timeout(FAREWELL, told).await;
            // What SSH reports for a connection that failed.
            255
        }
    };
    let _ = to_client.exit_status(status).await;
    let _ = to_client.close().await;
}

/// What the client asks the channel to run: a terminal if it requested one,
/// piped stdio otherwise. `None` if it closes the channel first.
async fn requested(from_client: &mut ChannelReadHalf) -> Option<ChannelRequest> {
    let (mut pty, mut env) = (None, Vec::new());
    let argv = loop {
        match from_client.wait().await? {
            ChannelMsg::RequestPty {
                term,
                col_width,
                row_height,
                ..
            } => pty = Some((term, col_width as u16, row_height as u16)),
            ChannelMsg::SetEnv {
                variable_name,
                variable_value,
                ..
            } => env.push((variable_name, variable_value)),
            ChannelMsg::RequestShell { .. } => break vec![],
            ChannelMsg::Exec { command, .. } => {
                let command = String::from_utf8_lossy(&command).into_owned();
                break vec!["/bin/sh".into(), "-c".into(), command];
            }
            ChannelMsg::RequestSubsystem { name, .. } if name == SFTP => {
                return Some(ChannelRequest::Sftp);
            }
            ChannelMsg::Close => return None,
            _ => {}
        }
    };
    Some(match pty {
        Some((term, cols, rows)) => ChannelRequest::Pty {
            term,
            cols,
            rows,
            argv,
        },
        None => ChannelRequest::Exec { argv, env },
    })
}

/// Carry the channel both ways until either end is done with it. The stream to
/// the guest is closed on return.
async fn bridge(
    mut from_client: ChannelReadHalf,
    to_client: &ChannelWriteHalf<Msg>,
    guest: Box<dyn Duplex>,
) -> End {
    let (mut from_guest, to_guest) = tokio::io::split(guest);
    let (queue, frames) = mpsc::channel(QUEUE);
    let mut feeding = tokio::spawn(feed(frames, to_guest));
    let end = tokio::select! {
        end = output(&mut from_guest, to_client) => end,
        end = input(&mut from_client, &queue) => end,
    };
    // Dropped now: the connection's loop waits on nobody for this channel.
    drop(from_client);
    if !matches!(end, End::Exited(_)) {
        // Nobody is left to read the process's output: tell it so. A guest
        // whose queue is full does not hear it.
        let _ = queue.try_send(Frame::Signal("HUP".to_string()));
        drop(queue);
        let _ = tokio::time::timeout(FAREWELL, &mut feeding).await;
    }
    feeding.abort();
    end
}

/// The guest's output to the client, as fast as the client grants window, and
/// no faster: past it, the guest waits.
async fn output(guest: &mut (impl AsyncRead + Unpin), client: &ChannelWriteHalf<Msg>) -> End {
    loop {
        let sent = match aio::recv(guest).await {
            Ok(Frame::Data(bytes)) => client.data_bytes(bytes).await,
            Ok(Frame::Stderr(bytes)) => client.extended_data_bytes(1, bytes).await,
            Ok(Frame::ExitStatus(status)) => return End::Exited(status),
            Ok(_) => Ok(()),
            Err(e) if e.kind() == ErrorKind::InvalidData => {
                return End::Failed(format!("the machine's guest: {e}"));
            }
            Err(_) => return End::Failed("the machine's guest went away".to_string()),
        };
        if sent.is_err() {
            return End::Closed;
        }
    }
}

/// The client's side of the channel, into the guest's `queue`.
async fn input(client: &mut ChannelReadHalf, queue: &mpsc::Sender<Frame>) -> End {
    while let Some(msg) = client.wait().await {
        let frame = match msg {
            ChannelMsg::Data { data } => Frame::Data(data.to_vec()),
            // Without it `echo x | ssh m wc -c` never finishes.
            ChannelMsg::Eof => Frame::Eof,
            ChannelMsg::WindowChange {
                col_width,
                row_height,
                ..
            } => Frame::WindowChange {
                cols: col_width as u16,
                rows: row_height as u16,
            },
            ChannelMsg::Signal { signal } => match signal_name(&signal) {
                Some(name) => Frame::Signal(name.to_string()),
                None => continue,
            },
            ChannelMsg::Close => break,
            _ => continue,
        };
        // A closed queue is a guest that reads no more. It still says how its
        // process ended, so the input is dropped and the channel stays.
        if tokio::time::timeout(STALL, queue.send(frame))
            .await
            .is_err()
        {
            let waited = STALL.as_secs();
            return End::Failed(format!(
                "the guest reads no input: gave up after {waited} s"
            ));
        }
    }
    End::Closed
}

fn signal_name(signal: &Sig) -> Option<&'static str> {
    match signal {
        Sig::TERM => Some("TERM"),
        Sig::INT => Some("INT"),
        Sig::HUP => Some("HUP"),
        Sig::KILL => Some("KILL"),
        Sig::QUIT => Some("QUIT"),
        _ => None,
    }
}

/// Write `frames` to the guest until it takes no more or none are left.
async fn feed(mut frames: mpsc::Receiver<Frame>, mut guest: impl AsyncWrite + Unpin) {
    while let Some(frame) = frames.recv().await {
        if aio::send(&mut guest, &frame).await.is_err() {
            return;
        }
    }
}
