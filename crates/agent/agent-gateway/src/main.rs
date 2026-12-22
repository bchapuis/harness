//! `agent-gateway`: the gateway of `docs/agent-gateway-spec.md` as a process. It joins the
//! cluster transport under a node id outside the voter roster, which each node
//! admits with `--client` (agent-gateway §4), and serves HTTP until a signal drains it.

use std::collections::BTreeMap;
use std::path::Path;
use std::path::PathBuf;
use std::sync::Arc;

use actor::Codec;
use actor::Event;
use actor::EventSink;
use actor::NodeId;
use actor_cluster::MembershipMode;
use actor_runtime::Encryption;
use actor_runtime::TcpCluster;
use agent::KindId;
use agent_gateway::GatewayConfig;
use agent_gateway::auth::InsecureTokens;
use agent_gateway::auth::StaticTokens;
use agent_gateway::auth::TokenVerifier;
use agent_gateway::auth::bind_is_loopback;

const USAGE: &str = "\
usage:
  agent-gateway [options]

options (defaults in parentheses):
  --http <host:port>    public HTTP address                 (127.0.0.1:8080)
  --secret <s>          cluster secret; must match the nodes' --secret
                                                            (agent-standalone)
  --id <n>              this gateway's node id, OUTSIDE 1..=--nodes; each node
                        must admit it with --client <n>=<host>   (100)
  --nodes <n>           the voter roster size (nodes are 1..=n)   (3)
  --peer <id>=<host>    a node's reachable host; repeat for the roster. Omit for
                        a single-host loopback cluster.     (all 127.0.0.1)
  --bind-host <addr>    interface the transport binds; 0.0.0.0 in a container
                                                            (127.0.0.1)
  --advertise-host <a>  host the nodes dial the gateway back at (default
                        --bind-host); must match the nodes' --client <host>
  --port-base <p>       node/client i's transport port = p+i-1     (7401)
  --kind <name>         a kind the nodes host; repeat per kind. MUST match the
                        nodes' deployment: an unknown name fails discovery.
                        (assistant worker, the kinds agent-node hosts)
  --tokens <path>       token file (`<principal> <token>` per line). Without it
                        the gateway runs INSECURE: the bearer token IS the principal.
                        Reloaded on SIGHUP (rotate tokens without a restart).
  --max-timeout-secs <n>
                        ceiling on a prompt's timeout_secs          (3600)
  --max-body-bytes <n>  max request body size in bytes                 (1048576)

Each request carries `Authorization: Bearer <token>`. The public side is
plaintext; terminate TLS at an ingress/LB. SIGTERM/SIGINT drains gracefully.";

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
    let mut http = "127.0.0.1:8080".to_string();
    // A fixed wire default, older than the node crate's rename: nodes and
    // gateways that rely on it must keep agreeing.
    let mut secret = "agent-standalone".to_string();
    let mut node_id: u64 = 100;
    let mut nodes: u64 = 3;
    let mut peer_hosts: BTreeMap<NodeId, String> = BTreeMap::new();
    let mut bind_host = "127.0.0.1".to_string();
    let mut advertise_host: Option<String> = None;
    let mut port_base: u16 = 7401;
    let mut token_file: Option<PathBuf> = None;
    let mut kinds: Vec<KindId> = Vec::new();
    let mut config = GatewayConfig::default();

    for pair in args.chunks(2) {
        let flag = pair[0].as_str();
        let value = pair
            .get(1)
            .ok_or_else(|| format!("{flag} requires a value"))?;
        match flag {
            "--http" => http = value.clone(),
            "--secret" => secret = value.clone(),
            "--id" => node_id = parse(flag, value)?,
            "--nodes" => nodes = parse(flag, value)?,
            "--peer" => {
                let (id, host) = value
                    .split_once('=')
                    .ok_or_else(|| format!("--peer expects <id>=<host>, got {value}"))?;
                peer_hosts.insert(NodeId::new(parse("--peer <id>", id)?), host.to_string());
            }
            "--bind-host" => bind_host = value.clone(),
            "--advertise-host" => advertise_host = Some(value.clone()),
            "--port-base" => port_base = parse(flag, value)?,
            "--tokens" => token_file = Some(PathBuf::from(value)),
            "--kind" if value.is_empty() => return Err("--kind expects a kind name".to_string()),
            "--kind" => kinds.push(KindId::new(value.clone())),
            "--max-timeout-secs" => config.max_timeout_secs = parse(flag, value)?,
            "--max-body-bytes" => config.max_body_bytes = parse(flag, value)?,
            other => return Err(format!("unknown flag: {other}")),
        }
    }
    if (1..=nodes).contains(&node_id) {
        return Err(format!(
            "--id {node_id} collides with the voter roster 1..={nodes}: the gateway must \
             use a non-voting id outside it"
        ));
    }
    if kinds.is_empty() {
        // The default: the kinds `agent-node` hosts.
        kinds = vec![KindId::new("assistant"), KindId::new("worker")];
    }

    let tokens: Arc<dyn TokenVerifier> = match &token_file {
        Some(path) => Arc::new(load_tokens(path)?),
        // The token is taken as the principal, unverified, so the bind must be
        // loopback: an unauthenticated gateway never faces the network (agent-gateway §8).
        None if !bind_is_loopback(&http) => {
            return Err(format!(
                "--tokens is required when --http is {http} (not loopback): an \
                 unauthenticated multi-tenant gateway must not face the network"
            ));
        }
        None => {
            eprintln!(
                "WARNING: no --tokens: the gateway is INSECURE; the bearer token is taken \
                 as the principal, unverified. Loopback only; provide --tokens to authenticate."
            );
            Arc::new(InsecureTokens)
        }
    };

    let node = NodeId::new(node_id);
    let system: TcpCluster = actor_runtime::start(actor_runtime::NodeConfig {
        node,
        voters: nodes,
        peer_hosts,
        clients: BTreeMap::new(),
        bind_host,
        advertise_host,
        port_base,
        cluster_secret: secret,
        // The nodes' codec: one codec for the whole transport.
        codec: Codec::Postcard,
        events: Arc::new(MembershipLog(node)),
        // The gateway sits inside the cluster's trust boundary (agent-gateway §8).
        encryption: Encryption::PlaintextTrusted,
        // `Static` without a detector observes membership and never drives
        // it: a client has nothing to elect and nothing to down.
        membership: Box::new(|_| MembershipMode::Static { detector: None }),
    })
    .await?;
    eprintln!("[gateway {node}] joined the cluster (client of nodes 1..={nodes})");

    let gateway = agent_gateway::connect(system.clone(), &kinds, tokens, config).await?;
    #[cfg(unix)]
    if let Some(path) = token_file {
        tokio::spawn(reload_on_sighup(node, gateway.clone(), path));
    }

    let listener = tokio::net::TcpListener::bind(&http)
        .await
        .map_err(|e| format!("bind http {http}: {e}"))?;
    eprintln!("[gateway {node}] listening on {http}");
    let stop = async move {
        actor_runtime::stop_signal().await;
        eprintln!("[gateway {node}] stop signal received; draining");
    };
    let served = agent_gateway::serve(listener, gateway, stop).await;
    // No leave: an id that left never rejoins (actor-cluster §5.3), and this
    // gateway comes back under the same one.
    system.stop();
    served.map_err(|e| format!("serve: {e}"))
}

fn parse<T: std::str::FromStr>(flag: &str, value: &str) -> Result<T, String>
where
    T::Err: std::fmt::Display,
{
    value.parse().map_err(|e| format!("{flag} {value}: {e}"))
}

fn load_tokens(path: &Path) -> Result<StaticTokens, String> {
    let text = std::fs::read_to_string(path)
        .map_err(|e| format!("read --tokens {}: {e}", path.display()))?;
    StaticTokens::parse(&text).map_err(|e| format!("--tokens {}: {e}", path.display()))
}

/// Swap in the re-read tokens file on each SIGHUP. A file that fails to load
/// keeps the current tokens, so a bad edit locks no principal out.
#[cfg(unix)]
async fn reload_on_sighup(
    node: NodeId,
    gateway: Arc<agent_gateway::Gateway<TcpCluster>>,
    path: PathBuf,
) {
    use tokio::signal::unix::SignalKind;
    use tokio::signal::unix::signal;
    let mut hup = match signal(SignalKind::hangup()) {
        Ok(hup) => hup,
        Err(e) => {
            eprintln!("[gateway {node}] cannot install SIGHUP handler; token reload disabled: {e}");
            return;
        }
    };
    while hup.recv().await.is_some() {
        match load_tokens(&path) {
            Ok(tokens) => {
                gateway.reload_tokens(Arc::new(tokens));
                eprintln!("[gateway {node}] reloaded --tokens {}", path.display());
            }
            Err(e) => eprintln!("[gateway {node}] reload failed, keeping the current tokens: {e}"),
        }
    }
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

    /// Agent-gateway §8: the refusal comes before the gateway joins or binds.
    #[tokio::test]
    async fn the_development_verifier_is_refused_off_loopback() {
        let args = ["--http", "0.0.0.0:8080"].map(str::to_string);
        let refused = run(&args).await.expect_err("refused");
        assert!(refused.starts_with("--tokens is required"), "{refused}");
    }
}
