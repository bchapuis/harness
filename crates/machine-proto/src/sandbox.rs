//! The sandbox protocol, version 1: what the agent sandbox's microVM tier
//! (sandbox §5.4) says to `guest/fc-agent`, the init of its guest.
//!
//! The host dials [`PORT`] and calls [`ping`], [`push`], [`exec`], and [`pull`]
//! in any sequence over the one connection; the guest runs [`serve`] over a
//! [`Guest`]. Built guest images speak the bytes below, so they do not change:
//!
//! - `{"op":"ping"}` → `{"ok":true}`
//! - `{"op":"push"}`, then a tar frame → `{"ok":true}`
//! - `{"op":"exec","command":s}` → `{"exit_code":n|null,"stdout":s,"stderr":s}`
//! - `{"op":"pull"}` → `{"ok":true}`, then a tar frame
//!
//! Each message is one frame, JSON unless it is a tar. A JSON frame is capped
//! at [`MAX_FRAME`] and a tar frame at [`MAX_TAR`]. Any reply may be
//! `{"error":s}` instead: the agent could not honor the request, and the
//! connection serves the next one.

use std::io;
use std::io::Read;
use std::io::Write;

use serde_json::Value;
use serde_json::json;

use crate::MAX_FRAME;
use crate::MAX_TAR;
use crate::frame;

/// The vsock port the sandbox's agent listens on.
pub const PORT: u32 = 52;

/// What a command left behind.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ExecOutcome {
    /// `None` when a signal ended the command.
    pub exit_code: Option<i32>,
    pub stdout: String,
    pub stderr: String,
}

/// What a sandbox guest does for its host: the three requests [`serve`] hands
/// on. An error is the agent's refusal: it reaches the host as the call's
/// [`CallError::Refused`], and the connection goes on.
pub trait Guest {
    /// Replace the workspace's contents with `tar`.
    fn push(&mut self, tar: &[u8]) -> io::Result<()>;

    /// Run `command` under `/bin/sh -c` in the workspace.
    fn exec(&mut self, command: &str) -> io::Result<ExecOutcome>;

    /// The workspace as a tar. One over [`MAX_TAR`] is refused for the guest.
    fn pull(&mut self) -> io::Result<Vec<u8>>;
}

/// Serve one connection's requests to its end. `Ok` is the host hanging up,
/// or sending a frame over its cap; an error is a transport failure mid-reply,
/// or a request that is not JSON.
pub fn serve(mut stream: impl Read + Write, guest: &mut impl Guest) -> io::Result<()> {
    let ok = || json!({"ok": true});
    let refused = |op: &str, e: io::Error| json!({"error": format!("{op}: {e}")});
    loop {
        let Ok(request) = frame::read(&mut stream, MAX_FRAME) else {
            return Ok(());
        };
        let request: Value = serde_json::from_slice(&request)
            .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
        let reply = match request["op"].as_str() {
            Some("ping") => ok(),
            Some("push") => {
                let tar = frame::read(&mut stream, MAX_TAR)?;
                match guest.push(&tar) {
                    Ok(()) => ok(),
                    Err(e) => refused("push", e),
                }
            }
            Some("exec") => match request["command"].as_str().map(|c| guest.exec(c)) {
                Some(Ok(outcome)) => json!({
                    "exit_code": outcome.exit_code,
                    "stdout": outcome.stdout,
                    "stderr": outcome.stderr,
                }),
                Some(Err(e)) => refused("exec", e),
                None => json!({"error": "exec: `command` must be a string"}),
            },
            Some("pull") => match guest.pull() {
                Ok(tar) if tar.len() <= MAX_TAR => {
                    send_json(&mut stream, &ok())?;
                    frame::write(&mut stream, &tar)?;
                    continue;
                }
                Ok(_) => refused("pull", crate::over_tar_cap()),
                Err(e) => refused("pull", e),
            },
            other => json!({"error": format!("unknown op {other:?}")}),
        };
        send_json(&mut stream, &reply)?;
    }
}

fn send_json(stream: &mut impl Write, value: &Value) -> io::Result<()> {
    frame::write(stream, value.to_string().as_bytes())
}

/// Why a call failed. Only a transport failure says the guest is lost.
#[derive(Debug)]
pub enum CallError {
    /// The agent answered that it could not honor the request. The connection
    /// and the guest are as they were.
    Refused(String),
    /// The connection failed, or the agent answered what the protocol does
    /// not allow.
    Transport(io::Error),
}

impl std::fmt::Display for CallError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            CallError::Refused(e) => write!(f, "agent: {e}"),
            CallError::Transport(e) => write!(f, "{e}"),
        }
    }
}

impl From<io::Error> for CallError {
    fn from(e: io::Error) -> CallError {
        CallError::Transport(e)
    }
}

#[cfg(feature = "tokio")]
pub use host::exec;
#[cfg(feature = "tokio")]
pub use host::ping;
#[cfg(feature = "tokio")]
pub use host::pull;
#[cfg(feature = "tokio")]
pub use host::push;

/// The host's four calls, each over a stream dialed to [`PORT`].
#[cfg(feature = "tokio")]
mod host {
    use tokio::io::AsyncRead;
    use tokio::io::AsyncWrite;

    use super::*;
    use crate::aio;

    /// Whether the agent serves.
    pub async fn ping(agent: &mut (impl AsyncRead + AsyncWrite + Unpin)) -> Result<(), CallError> {
        request(agent, json!({"op": "ping"})).await?;
        expect_ok(reply(agent).await?)
    }

    /// Replace the guest's `/workspace` with `tar`.
    pub async fn push(
        agent: &mut (impl AsyncRead + AsyncWrite + Unpin),
        tar: &[u8],
    ) -> Result<(), CallError> {
        request(agent, json!({"op": "push"})).await?;
        aio::write(agent, tar).await?;
        expect_ok(reply(agent).await?)
    }

    /// Run `command` under `/bin/sh -c` in the guest's `/workspace`. A nonzero
    /// exit is an outcome, not an error.
    pub async fn exec(
        agent: &mut (impl AsyncRead + AsyncWrite + Unpin),
        command: &str,
    ) -> Result<ExecOutcome, CallError> {
        request(agent, json!({"op": "exec", "command": command})).await?;
        let reply = reply(agent).await?;
        if let Some(e) = reply.get("error").and_then(Value::as_str) {
            return Err(CallError::Refused(e.to_string()));
        }
        let stream = |key| reply.get(key).and_then(Value::as_str).unwrap_or("");
        Ok(ExecOutcome {
            exit_code: reply
                .get("exit_code")
                .and_then(Value::as_i64)
                .and_then(|code| i32::try_from(code).ok()),
            stdout: stream("stdout").to_string(),
            stderr: stream("stderr").to_string(),
        })
    }

    /// The guest's `/workspace` as a tar of at most [`MAX_TAR`] bytes.
    pub async fn pull(
        agent: &mut (impl AsyncRead + AsyncWrite + Unpin),
    ) -> Result<Vec<u8>, CallError> {
        request(agent, json!({"op": "pull"})).await?;
        expect_ok(reply(agent).await?)?;
        Ok(aio::read(agent, MAX_TAR).await?)
    }

    async fn request(agent: &mut (impl AsyncWrite + Unpin), request: Value) -> io::Result<()> {
        aio::write(agent, request.to_string().as_bytes()).await
    }

    async fn reply(agent: &mut (impl AsyncRead + Unpin)) -> io::Result<Value> {
        let body = aio::read(agent, MAX_FRAME).await?;
        serde_json::from_slice(&body).map_err(|e| io::Error::other(format!("bad frame: {e}")))
    }

    fn expect_ok(reply: Value) -> Result<(), CallError> {
        if reply.get("ok").and_then(Value::as_bool) == Some(true) {
            return Ok(());
        }
        match reply.get("error").and_then(Value::as_str) {
            Some(e) => Err(CallError::Refused(e.to_string())),
            None => Err(CallError::Transport(io::Error::other(format!(
                "unexpected reply: {reply}"
            )))),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Answers from a script, and records what it was asked.
    #[derive(Default)]
    struct Scripted {
        pushed: Vec<Vec<u8>>,
        ran: Vec<String>,
        workspace: Vec<u8>,
    }

    impl Guest for Scripted {
        fn push(&mut self, tar: &[u8]) -> io::Result<()> {
            self.pushed.push(tar.to_vec());
            Ok(())
        }

        fn exec(&mut self, command: &str) -> io::Result<ExecOutcome> {
            self.ran.push(command.to_string());
            if command == "refuse" {
                return Err(io::Error::other("no shell"));
            }
            Ok(ExecOutcome {
                exit_code: (command != "killed").then_some(7),
                stdout: "out".to_string(),
                stderr: "err".to_string(),
            })
        }

        fn pull(&mut self) -> io::Result<Vec<u8>> {
            Ok(self.workspace.clone())
        }
    }

    /// A host's bytes in, the guest's bytes out.
    struct Wire<'a> {
        input: &'a [u8],
        output: Vec<u8>,
    }

    impl Read for Wire<'_> {
        fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
            self.input.read(buf)
        }
    }

    impl Write for Wire<'_> {
        fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
            self.output.write(buf)
        }

        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }

    /// Serve `requests`, each one frame, and return the reply frames.
    fn served(guest: &mut Scripted, requests: &[&[u8]]) -> Vec<Vec<u8>> {
        let mut input = Vec::new();
        for request in requests {
            frame::write(&mut input, request).expect("request");
        }
        let mut wire = Wire {
            input: &input,
            output: Vec::new(),
        };
        serve(&mut wire, guest).expect("serve");
        let mut output = &wire.output[..];
        let mut replies = Vec::new();
        while !output.is_empty() {
            replies.push(frame::read(&mut output, MAX_TAR).expect("reply"));
        }
        replies
    }

    fn json_of(reply: &[u8]) -> Value {
        serde_json::from_slice(reply).expect("a JSON reply")
    }

    /// The requests as a host built before this module wrote them, and the
    /// replies as a guest built before it read them.
    #[test]
    fn the_guest_answers_the_bytes_of_version_1() {
        let mut guest = Scripted {
            workspace: b"a tar".to_vec(),
            ..Scripted::default()
        };
        let replies = served(
            &mut guest,
            &[
                br#"{"op":"ping"}"#,
                br#"{"op":"push"}"#,
                b"pushed tar",
                br#"{"op":"exec","command":"make"}"#,
                br#"{"command":"killed","op":"exec"}"#,
                br#"{"op":"pull"}"#,
            ],
        );
        assert_eq!(guest.pushed, [b"pushed tar".to_vec()]);
        assert_eq!(guest.ran, ["make", "killed"]);
        assert_eq!(replies.len(), 6);
        assert_eq!(replies[0], br#"{"ok":true}"#);
        assert_eq!(replies[1], br#"{"ok":true}"#);
        assert_eq!(
            json_of(&replies[2]),
            json!({"exit_code": 7, "stdout": "out", "stderr": "err"})
        );
        assert_eq!(json_of(&replies[3])["exit_code"], Value::Null);
        assert_eq!(replies[4], br#"{"ok":true}"#);
        assert_eq!(replies[5], b"a tar");
    }

    #[test]
    fn a_refusal_is_a_reply_and_the_connection_goes_on() {
        let mut guest = Scripted {
            workspace: vec![0; MAX_TAR + 1],
            ..Scripted::default()
        };
        let replies = served(
            &mut guest,
            &[
                br#"{"op":"no-such-op"}"#,
                br#"{"op":"exec","command":42}"#,
                br#"{"op":"exec","command":"refuse"}"#,
                br#"{"op":"pull"}"#,
                br#"{"op":"ping"}"#,
            ],
        );
        let error = |reply: &[u8]| json_of(reply)["error"].as_str().expect("error").to_string();
        assert!(error(&replies[0]).contains("unknown op"));
        assert!(error(&replies[1]).contains("must be a string"));
        assert_eq!(error(&replies[2]), "exec: no shell");
        assert!(
            error(&replies[3]).contains("sync cap"),
            "no tar frame follows"
        );
        assert_eq!(replies[4], br#"{"ok":true}"#);
        assert_eq!(replies.len(), 5);
    }

    #[test]
    fn a_request_that_is_not_json_ends_the_connection_with_an_error() {
        let mut input = Vec::new();
        frame::write(&mut input, b"not json").expect("request");
        let mut wire = Wire {
            input: &input,
            output: Vec::new(),
        };
        assert!(serve(&mut wire, &mut Scripted::default()).is_err());
    }

    #[cfg(feature = "tokio")]
    mod host {
        use tokio::io::AsyncReadExt;

        use super::*;
        use crate::sandbox;

        /// A guest thread serving `guest` on the far end of a socket pair.
        fn agent(guest: Scripted) -> tokio::net::UnixStream {
            let (near, far) = std::os::unix::net::UnixStream::pair().expect("pair");
            // The thread stands in for the guest's whole agent.
            #[allow(clippy::disallowed_methods)]
            std::thread::spawn(move || serve(far, &mut { guest }));
            near.set_nonblocking(true).expect("nonblocking");
            tokio::net::UnixStream::from_std(near).expect("a tokio stream")
        }

        #[tokio::test]
        async fn the_four_calls_reach_a_served_guest() {
            let mut agent = agent(Scripted {
                workspace: b"a tar".to_vec(),
                ..Scripted::default()
            });
            sandbox::ping(&mut agent).await.expect("ping");
            sandbox::push(&mut agent, b"pushed").await.expect("push");
            let outcome = sandbox::exec(&mut agent, "make").await.expect("exec");
            assert_eq!(outcome.exit_code, Some(7));
            assert_eq!(
                (outcome.stdout.as_str(), outcome.stderr.as_str()),
                ("out", "err")
            );
            let killed = sandbox::exec(&mut agent, "killed").await.expect("exec");
            assert_eq!(killed.exit_code, None);
            let refused = sandbox::exec(&mut agent, "refuse").await;
            assert!(
                matches!(&refused, Err(CallError::Refused(e)) if e == "exec: no shell"),
                "{refused:?}"
            );
            assert_eq!(sandbox::pull(&mut agent).await.expect("pull"), b"a tar");
        }

        /// The request a built guest image reads, byte for byte.
        #[tokio::test]
        async fn the_host_sends_the_bytes_of_version_1() {
            let (mut host, mut guest) = tokio::io::duplex(1024);
            crate::aio::write(&mut guest, br#"{"ok":true}"#)
                .await
                .expect("reply");
            sandbox::ping(&mut host).await.expect("ping");
            let mut request = vec![0u8; 4 + 13];
            guest.read_exact(&mut request).await.expect("request");
            assert_eq!(request, b"\x0d\0\0\0{\"op\":\"ping\"}");
        }

        #[tokio::test]
        async fn a_reply_the_protocol_does_not_allow_is_a_transport_failure() {
            let (mut host, mut guest) = tokio::io::duplex(1024);
            crate::aio::write(&mut guest, br#"{"neither":1}"#)
                .await
                .expect("reply");
            let odd = sandbox::ping(&mut host).await;
            assert!(matches!(odd, Err(CallError::Transport(_))), "{odd:?}");

            // A frame prefix that lies about its size is refused by the cap.
            let (mut host, mut guest) = tokio::io::duplex(1024);
            tokio::io::AsyncWriteExt::write_all(&mut guest, &u32::MAX.to_le_bytes())
                .await
                .expect("prefix");
            let huge = sandbox::ping(&mut host).await;
            assert!(
                matches!(&huge, Err(CallError::Transport(e)) if e.to_string().contains("cap")),
                "{huge:?}"
            );
        }
    }
}
