//! The node's admin socket: how the one-shot subcommands reach the cluster.
//!
//! A CLI process is too short-lived to join the cluster itself: the failure
//! detector never sees it alive. So each node listens on a socket, takes one
//! JSON request per connection, issues the entity command as the member it
//! already is, and answers with one JSON reply. The socket carries no
//! authentication, which is why it belongs on loopback.

use std::time::Duration;

use entity::Entities;
use machine_entity::AddKey;
use machine_entity::MachineError;
use machine_entity::Provision;
use machine_entity::RevokeKey;
use machine_entity::SetEgress;
use machine_entity::Status;
use machine_entity::StatusReply;
use serde::Deserialize;
use serde::Serialize;
use tokio::io::AsyncBufReadExt;
use tokio::io::AsyncWriteExt;
use tokio::io::BufReader;
use tokio::net::TcpListener;
use tokio::net::TcpStream;

use crate::door::NodeMachine;

/// Long, because provisioning imports the whole base image.
const TIMEOUT: Duration = Duration::from_secs(180);

#[derive(Clone, Serialize, Deserialize)]
pub struct AdminRequest {
    pub machine: String,
    pub command: Command,
}

#[derive(Clone, Serialize, Deserialize)]
pub enum Command {
    Provision(Provision),
    Status,
    AddKey(AddKey),
    RevokeKey(RevokeKey),
    SetEgress(SetEgress),
}

#[derive(Serialize, Deserialize)]
pub enum AdminReply {
    Done,
    Status(Box<StatusReply>),
    /// The machine's own answer, the same from every node.
    Refused(MachineError),
    /// The command did not land: another attempt may.
    Unavailable(String),
}

async fn read_line(stream: &mut BufReader<TcpStream>) -> std::io::Result<String> {
    let mut line = String::new();
    stream.read_line(&mut line).await?;
    Ok(line)
}

async fn write_line(stream: &mut BufReader<TcpStream>, json: &str) -> std::io::Result<()> {
    stream.write_all(format!("{json}\n").as_bytes()).await?;
    stream.flush().await
}

/// Serve admin requests until the process ends.
pub async fn serve(listener: TcpListener, machines: Entities<NodeMachine>) {
    loop {
        let Ok((stream, _)) = listener.accept().await else {
            continue;
        };
        let machines = machines.clone();
        tokio::spawn(async move {
            let mut stream = BufReader::new(stream);
            let Ok(line) = read_line(&mut stream).await else {
                return;
            };
            let reply = match serde_json::from_str(&line) {
                Ok(request) => dispatch(request, &machines).await,
                Err(e) => AdminReply::Unavailable(format!("malformed admin request: {e}")),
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
        Command::Status => {
            return match entity.ask_timeout(Status, TIMEOUT).await {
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
/// still assembling settles nothing, so the nodes are tried for 15 seconds.
pub async fn call(addrs: &[String], request: AdminRequest) -> Result<AdminReply, String> {
    let request = serde_json::to_string(&request).map_err(|e| e.to_string())?;
    let mut last = "no --admin address given".to_string();
    for round in 0..30 {
        for addr in addrs {
            let attempt = async {
                let mut stream = BufReader::new(TcpStream::connect(addr).await?);
                write_line(&mut stream, &request).await?;
                read_line(&mut stream).await
            };
            let reply = attempt.await.map_err(|e| e.to_string()).and_then(|line| {
                serde_json::from_str(&line).map_err(|e| format!("malformed admin reply: {e}"))
            });
            match reply {
                Ok(AdminReply::Unavailable(why)) | Err(why) => last = format!("{addr}: {why}"),
                Ok(reply) => return Ok(reply),
            }
        }
        if round == 0 {
            eprintln!("cluster still assembling ({last}); retrying");
        }
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
    Err(last)
}
