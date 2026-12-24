//! The node's admin socket: how the one-shot subcommands reach the cluster.
//!
//! A CLI process is too short-lived to join the cluster itself: the failure
//! detector never sees it alive. So each node listens on a socket, takes one
//! JSON request per connection, issues the entity command as the member it
//! already is, and answers with one JSON reply. The socket carries no
//! authentication, which is why it belongs on loopback.

use std::time::Duration;

use entity::Entities;
use machine::AddKey;
use machine::MachineError;
use machine::Provision;
use machine::ReadStatus;
use machine::RevokeKey;
use machine::SetBaseImage;
use machine::SetEgress;
use machine::StatusReply;
use serde::Deserialize;
use serde::Serialize;
use tokio::io::AsyncBufReadExt;
use tokio::io::AsyncReadExt;
use tokio::io::AsyncWriteExt;
use tokio::io::BufReader;
use tokio::net::TcpListener;
use tokio::net::TcpStream;

use crate::node::NodeMachine;

/// Long enough for a command that waits for its shard's leader.
const TIMEOUT: Duration = Duration::from_secs(30);

/// The bound on one line, a request or a reply. The longest holds a machine's
/// keys or its allowed destinations.
const MAX_LINE_BYTES: u64 = 1024 * 1024;

/// How long a client that connected may take to send its request.
const REQUEST_TIMEOUT: Duration = Duration::from_secs(10);

/// How long [`call`] waits for one node's reply: the command's own time and
/// a little.
const REPLY_TIMEOUT: Duration = Duration::from_secs(35);

/// How long [`call`] tries the nodes: a cluster assembles well within it.
const CALL_TIMEOUT: Duration = Duration::from_secs(60);

#[derive(Clone, Serialize, Deserialize)]
pub struct AdminRequest {
    pub machine: String,
    pub command: Command,
}

#[derive(Clone, Serialize, Deserialize)]
pub enum Command {
    Provision(Provision),
    ReadStatus,
    AddKey(AddKey),
    RevokeKey(RevokeKey),
    SetEgress(SetEgress),
    SetBaseImage(SetBaseImage),
}

#[derive(Serialize, Deserialize)]
pub enum AdminReply {
    Done,
    Status(Box<StatusReply>),
    /// The machine's own answer, the same from every node.
    Refused(MachineError),
    /// The command did not land: another attempt may.
    Unavailable(String),
    /// The node cannot read the request, and will not read it a second time.
    Malformed(String),
}

async fn read_line(stream: &mut BufReader<TcpStream>) -> std::io::Result<String> {
    let mut line = String::new();
    stream.take(MAX_LINE_BYTES).read_line(&mut line).await?;
    match line.ends_with('\n') {
        true => Ok(line),
        false => Err(std::io::Error::other(format!(
            "no whole line within {MAX_LINE_BYTES} bytes"
        ))),
    }
}

async fn write_line(stream: &mut BufReader<TcpStream>, json: &str) -> std::io::Result<()> {
    stream.write_all(format!("{json}\n").as_bytes()).await?;
    stream.flush().await
}

/// Serve admin requests until the process ends.
pub async fn serve(listener: TcpListener, machines: Entities<NodeMachine>) {
    loop {
        let Ok((stream, _)) = listener.accept().await else {
            // Out of descriptors, most likely: let some close.
            tokio::time::sleep(Duration::from_millis(100)).await;
            continue;
        };
        let machines = machines.clone();
        tokio::spawn(async move {
            let mut stream = BufReader::new(stream);
            let read = tokio::time::timeout(REQUEST_TIMEOUT, read_line(&mut stream)).await;
            let Ok(Ok(line)) = read else {
                return;
            };
            let reply = match serde_json::from_str(&line) {
                Ok(request) => dispatch(request, &machines).await,
                Err(e) => AdminReply::Malformed(format!("malformed admin request: {e}")),
            };
            let reply = serde_json::to_string(&reply).expect("a reply encodes");
            let _ = write_line(&mut stream, &reply).await;
        });
    }
}

async fn dispatch(request: AdminRequest, machines: &Entities<NodeMachine>) -> AdminReply {
    let entity = machines.entity(request.machine);
    let outcome = match request.command {
        Command::Provision(provision) => entity.ask_timeout(provision, TIMEOUT).await,
        Command::AddKey(key) => entity.ask_timeout(key, TIMEOUT).await,
        Command::RevokeKey(key) => entity.ask_timeout(key, TIMEOUT).await,
        Command::SetEgress(egress) => entity.ask_timeout(egress, TIMEOUT).await,
        Command::SetBaseImage(image) => entity.ask_timeout(image, TIMEOUT).await,
        Command::ReadStatus => {
            return match entity.ask_timeout(ReadStatus, TIMEOUT).await {
                Ok(status) => AdminReply::Status(Box::new(status)),
                Err(e) => AdminReply::Unavailable(e.to_string()),
            };
        }
    };
    match outcome {
        Ok(Ok(())) => AdminReply::Done,
        Ok(Err(refusal)) => AdminReply::Refused(refusal),
        Err(e) => AdminReply::Unavailable(e.to_string()),
    }
}

/// Send `request` to the nodes' admin sockets in turn until one settles it.
/// Any answer from the machine settles it, a refusal included. A cluster
/// still assembling settles nothing, so the nodes are tried again, for a
/// minute in all.
pub async fn call(addrs: &[String], request: AdminRequest) -> Result<AdminReply, String> {
    call_within(addrs, request, REPLY_TIMEOUT, CALL_TIMEOUT).await
}

async fn call_within(
    addrs: &[String],
    request: AdminRequest,
    reply_timeout: Duration,
    timeout: Duration,
) -> Result<AdminReply, String> {
    let request = serde_json::to_string(&request).map_err(|e| e.to_string())?;
    let mut last = "no --admin address given".to_string();
    let deadline = tokio::time::Instant::now() + timeout;
    let mut told = false;
    loop {
        for addr in addrs {
            let attempt = async {
                let mut stream = BufReader::new(TcpStream::connect(addr).await?);
                write_line(&mut stream, &request).await?;
                read_line(&mut stream).await
            };
            let bound = deadline.min(tokio::time::Instant::now() + reply_timeout);
            let reply = match tokio::time::timeout_at(bound, attempt).await {
                Ok(Ok(line)) => {
                    serde_json::from_str(&line).map_err(|e| format!("malformed admin reply: {e}"))
                }
                Ok(Err(e)) => Err(e.to_string()),
                Err(_) => Err("no reply in time".to_string()),
            };
            match reply {
                Ok(AdminReply::Unavailable(why)) | Err(why) => last = format!("{addr}: {why}"),
                Ok(reply) => return Ok(reply),
            }
        }
        if tokio::time::Instant::now() >= deadline {
            return Err(last);
        }
        if !told {
            eprintln!("no node settled it ({last}); the cluster may still assemble, retrying");
            told = true;
        }
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A socket that answers each request with `reply`, or never.
    async fn node(reply: Option<&'static str>) -> String {
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let addr = listener.local_addr().expect("address").to_string();
        tokio::spawn(async move {
            let mut silent = Vec::new();
            loop {
                let (stream, _) = listener.accept().await.expect("accept");
                let mut stream = BufReader::new(stream);
                read_line(&mut stream).await.expect("a request");
                match reply {
                    Some(reply) => write_line(&mut stream, reply).await.expect("reply"),
                    None => silent.push(stream),
                }
            }
        });
        addr
    }

    async fn status(addrs: &[String]) -> Result<AdminReply, String> {
        let request = AdminRequest {
            machine: "dev-box".into(),
            command: Command::ReadStatus,
        };
        let (reply, all) = (Duration::from_millis(200), Duration::from_secs(1));
        let call = call_within(addrs, request, reply, all);
        let called = tokio::time::timeout(Duration::from_secs(20), call).await;
        called.expect("the call has a bound")
    }

    #[tokio::test]
    async fn a_node_that_never_replies_is_passed_over() {
        let addrs = [node(None).await, node(Some("\"Done\"")).await];
        assert!(matches!(status(&addrs).await, Ok(AdminReply::Done)));
        let failed = status(&addrs[..1]).await;
        assert!(failed.is_err_and(|e| e.contains("no reply in time")));
    }

    #[tokio::test]
    async fn a_request_the_node_cannot_read_is_not_sent_again() {
        let addrs = [node(Some("{\"Malformed\":\"no\"}")).await];
        assert!(matches!(status(&addrs).await, Ok(AdminReply::Malformed(_))));
    }

    #[tokio::test]
    async fn a_line_without_an_end_is_refused_at_the_bound() {
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let addr = listener.local_addr().expect("address");
        let endless = tokio::spawn(async move {
            let mut stream = TcpStream::connect(addr).await.expect("connect");
            while stream.write_all(&[b'x'; 64 * 1024]).await.is_ok() {}
        });
        let (stream, _) = listener.accept().await.expect("accept");
        let read = read_line(&mut BufReader::new(stream)).await;
        assert!(
            read.expect_err("refused")
                .to_string()
                .contains("whole line")
        );
        endless.await.expect("no panic");
    }
}
