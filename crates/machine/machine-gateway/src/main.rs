//! `machine-gateway`: the gateway of `docs/machine-gateway-spec.md` as a
//! process. It joins the cluster transport under a node id outside the voter
//! roster, which each node admits with `--client` (machine-gateway §5), and
//! serves SSH until a signal stops it.

mod cluster;

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use actor::Codec;
use actor::Event;
use actor::EventSink;
use actor::NodeId;
use actor_cluster::MembershipMode;
use actor_runtime::Encryption;
use actor_runtime::TcpCluster;
use entity::EntityExt;
use entity::EntityId;
use machine::MACHINE_TYPE;
use machine::relay::Relays;
use machine_gateway::serve_connection;

use crate::cluster::ClusterGateway;
use crate::cluster::GatewayMachine;

const USAGE: &str = "\
usage:
  machine-gateway --ssh <port>=<machine> [--ssh …] [options]

options (defaults in parentheses):
  --ssh <port>=<machine>   the machine an SSH port serves; repeat per machine.
                        One per port, because SSH presents the host key before
                        any user name could pick a machine.
  --ssh-host <host>     interface the SSH ports bind             (127.0.0.1)
  --secret <s>          cluster secret; must match the nodes' --secret, which
                        also opens their relays. Required unless --bind-host
                        is loopback                                  (none)
  --id <n>              this gateway's node id, OUTSIDE 1..=--nodes; each node
                        must admit it with --client <n>=<host>   (100)
  --nodes <n>           the voter roster size (nodes are 1..=n)   (3)
  --peer <id>=<host>    a node's reachable host; repeat for the roster. Omit for
                        a single-host loopback cluster.     (all 127.0.0.1)
  --bind-host <addr>    interface the transport binds; 0.0.0.0 in a container
                                                            (127.0.0.1)
  --advertise-host <a>  host the nodes dial the gateway back at (default
                        --bind-host); must match the nodes' --client <host>
  --port-base <p>       node/client i's transport port = p+i-1     (7601)
  --relay-base <p>      node i's relay port = p+i-1; must match the nodes'
                        --relay-base                               (7651)

A client authenticates with a key the machine authorizes (machine-node key).
The gateway holds no key and no machine: any gateway serves any machine, and a
session survives nothing but its own gateway and its machine's node.";

/// How long the gateway waits for a node's machines to gossip in.
const DISCOVERY_TIMEOUT: Duration = Duration::from_secs(30);

#[tokio::main]
async fn main() {
    let args: Vec<String> = std::env::args().skip(1).collect();
    if matches!(args.first().map(String::as_str), Some("--help" | "-h")) {
        println!("{USAGE}");
        return;
    }
    if let Err(message) = run(&args).await {
        eprintln!("error: {message}\n\n{USAGE}");
        std::process::exit(1);
    }
}

async fn run(args: &[String]) -> Result<(), String> {
    let mut ports: BTreeMap<u16, String> = BTreeMap::new();
    let mut ssh_host = "127.0.0.1".to_string();
    let mut secret: Option<String> = None;
    let mut node_id: u64 = 100;
    let mut nodes: u64 = 3;
    let mut peer_hosts: BTreeMap<NodeId, String> = BTreeMap::new();
    let mut bind_host = "127.0.0.1".to_string();
    let mut advertise_host: Option<String> = None;
    let mut port_base: u16 = 7601;
    let mut relay_base: u16 = 7651;

    for pair in args.chunks(2) {
        let flag = pair[0].as_str();
        let value = pair
            .get(1)
            .ok_or_else(|| format!("{flag} requires a value"))?;
        let split = || {
            let pair = value.split_once('=');
            pair.ok_or_else(|| format!("{flag} expects <key>=<value>, got {value}"))
        };
        match flag {
            "--ssh" => {
                let (port, machine) = split()?;
                ports.insert(parse(flag, port)?, machine.to_string());
            }
            "--ssh-host" => ssh_host = value.clone(),
            "--secret" => secret = Some(value.clone()),
            "--id" => node_id = parse(flag, value)?,
            "--nodes" => nodes = parse(flag, value)?,
            "--peer" => {
                let (id, host) = split()?;
                peer_hosts.insert(NodeId::new(parse(flag, id)?), host.to_string());
            }
            "--bind-host" => bind_host = value.clone(),
            "--advertise-host" => advertise_host = Some(value.clone()),
            "--port-base" => port_base = parse(flag, value)?,
            "--relay-base" => relay_base = parse(flag, value)?,
            other => return Err(format!("unknown flag: {other}")),
        }
    }
    if (1..=nodes).contains(&node_id) {
        return Err(format!(
            "--id {node_id} collides with the voter roster 1..={nodes}: the gateway must \
             use a non-voting id outside it"
        ));
    }
    if ports.is_empty() {
        return Err("no --ssh given: the gateway would serve no machine".to_string());
    }
    let relays = (1..=nodes).map(|id| {
        let host = peer_hosts.get(&NodeId::new(id));
        let host = host.map_or("127.0.0.1", String::as_str);
        relay_address(host, relay_base, id)
    });
    let relays = relays.collect::<Result<Vec<String>, String>>()?;

    let node = NodeId::new(node_id);
    let system: TcpCluster = actor_runtime::start(actor_runtime::NodeConfig {
        node,
        voters: nodes,
        peer_hosts,
        clients: BTreeMap::new(),
        bind_host,
        advertise_host,
        port_base,
        cluster_secret: secret.clone(),
        // The nodes' codec: one codec for the whole transport.
        codec: Codec::Postcard,
        events: Arc::new(MembershipLog(node)),
        // The gateway sits inside the cluster's trust boundary
        // (machine-gateway §7).
        encryption: Encryption::PlaintextTrusted,
        // `Static` without a detector observes membership and never drives
        // it: a client has nothing to elect and nothing to down.
        membership: Box::new(|_| MembershipMode::Static { detector: None }),
    })
    .await?;
    eprintln!("[gateway {node}] joined the cluster (client of nodes 1..={nodes})");

    let deadline = tokio::time::Instant::now() + DISCOVERY_TIMEOUT;
    let machines = loop {
        if let Some(machines) = system.entities_client::<GatewayMachine>(MACHINE_TYPE) {
            break machines;
        }
        if tokio::time::Instant::now() >= deadline {
            return Err(
                "no node's machines gossiped into the gateway within the discovery timeout: is \
                 the cluster up, the --secret matching, and this gateway admitted with --client \
                 on the nodes?"
                    .to_string(),
            );
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
    };

    // The relays read no secret as an empty one (machine §3.5).
    let relays = Relays::new(relays, secret.unwrap_or_default());
    let gateway = Arc::new(ClusterGateway::new(system.clone(), machines, relays));
    let mut listeners = Vec::new();
    for (port, name) in &ports {
        let bare = bare_host(&ssh_host);
        let listener = tokio::net::TcpListener::bind((bare, *port)).await;
        let listener = listener.map_err(|e| format!("--ssh {port}={name}: bind {bare}: {e}"))?;
        let addr = listener.local_addr().map_err(|e| e.to_string())?;
        let machine = EntityId::new(MACHINE_TYPE, name.clone());
        eprintln!("[gateway {node}] ssh gateway for {machine} on {addr}");
        let serving = serve_ssh(listener, machine, Arc::clone(&gateway), node);
        listeners.push(tokio::spawn(serving));
    }

    actor_runtime::stop_signal().await;
    // A member of a stopped client never terminates in the nodes' view, so the
    // gateway ends its attachments itself. One that is killed leaves them until
    // it runs again under the same node id, when its old members are seen dead.
    eprintln!("[gateway {node}] stop signal received; ending this gateway's attachments");
    for listener in listeners {
        listener.abort();
    }
    match gateway.stop().await {
        0 => eprintln!("[gateway {node}] every attachment has ended; stopping"),
        left => eprintln!(
            "[gateway {node}] {left} attachment(s) not confirmed ended; stopping. One whose machine \
             still boots ends once it has booted; any other when a gateway next joins under this \
             node id"
        ),
    }
    // No leave: an id that left never rejoins (actor-cluster §5.3), and this
    // gateway comes back under the same one.
    system.stop();
    Ok(())
}

/// Serve SSH connections to `machine` until the process ends.
async fn serve_ssh(
    listener: tokio::net::TcpListener,
    machine: EntityId,
    gateway: Arc<ClusterGateway>,
    node: NodeId,
) {
    loop {
        let (stream, peer) = match listener.accept().await {
            Ok(accepted) => accepted,
            Err(e) => {
                eprintln!("[gateway {node}] ssh {machine}: accept: {e}");
                tokio::time::sleep(Duration::from_millis(100)).await;
                continue;
            }
        };
        // A session's keystrokes are small writes.
        let _ = stream.set_nodelay(true);
        let (machine, gateway) = (machine.clone(), Arc::clone(&gateway));
        tokio::spawn(async move {
            let served =
                serve_connection(stream, machine.clone(), Arc::clone(&gateway), gateway).await;
            if let Err(e) = served {
                eprintln!("[gateway {node}] ssh {machine} from {peer}: {e}");
            }
        });
    }
}

/// A host without the brackets an IPv6 address may be written in.
fn bare_host(host: &str) -> &str {
    let inner = host.strip_prefix('[').and_then(|h| h.strip_suffix(']'));
    inner.unwrap_or(host)
}

/// Where node `id`'s relay listens on `host`, as a dial takes it.
fn relay_address(host: &str, relay_base: u16, id: u64) -> Result<String, String> {
    let port = u16::try_from(u64::from(relay_base) + id - 1)
        .map_err(|_| format!("node {id} has no relay port above --relay-base {relay_base}"))?;
    let host = bare_host(host);
    Ok(match host.contains(':') {
        true => format!("[{host}]:{port}"),
        false => format!("{host}:{port}"),
    })
}

fn parse<T: std::str::FromStr>(flag: &str, value: &str) -> Result<T, String>
where
    T::Err: std::fmt::Display,
{
    value.parse().map_err(|e| format!("{flag} {value}: {e}"))
}

/// Membership and reachability transitions on standard error.
struct MembershipLog(NodeId);

impl EventSink for MembershipLog {
    fn emit(&self, event: Event) {
        if event.is_membership() {
            eprintln!("[gateway {}] {event:?}", self.0);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_relay_address_can_be_dialed_whatever_the_hosts_form() {
        let at = |host| relay_address(host, 7651, 2);
        assert_eq!(at("node-2").unwrap(), "node-2:7652");
        assert_eq!(at("fd00::2").unwrap(), "[fd00::2]:7652");
        assert_eq!(at("[fd00::2]").unwrap(), "[fd00::2]:7652");
        assert!(relay_address("node-2", u16::MAX, 2).is_err());
    }
}
