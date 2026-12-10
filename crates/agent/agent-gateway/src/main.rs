//! `agent-gateway`: the edge of `docs/agent-gateway-spec.md` as a process. It joins the
//! cluster transport under a node id outside the voter roster, which each node
//! admits with `--client` (agent-gateway §4), and serves HTTP until a signal drains it.

use std::collections::BTreeMap;
use std::path::Path;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use actor_cluster::MembershipMode;
use actor_core::Codec;
use actor_core::Event;
use actor_core::EventSink;
use actor_core::NodeId;
use actor_runtime::Encryption;
use actor_runtime::JoinOptions;
use actor_runtime::TcpCluster;
use agent_core::KindId;
use agent_gateway::Limits;
use agent_gateway::auth::InsecureTokens;
use agent_gateway::auth::StaticTokens;
use agent_gateway::auth::TokenVerifier;
use agent_gateway::auth::bind_is_loopback;

const USAGE: &str = "\
usage:
  agent-gateway [options]

options (defaults in parentheses):
  --bind <host:port>    public HTTP bind                    (127.0.0.1:8080)
  --secret <s>          cluster secret; must match the nodes' --secret
                                                            (agent-standalone)
  --node-id <n>         this gateway's node id, OUTSIDE 1..=--nodes; each node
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
  --auth-tokens <path>  tenants file (`<principal> <token>` per line). Without it
                        the gateway runs INSECURE: the bearer token IS the tenant.
                        Reloaded on SIGHUP (rotate tokens without a restart).
  --max-within-secs <n> ceiling on a prompt's within_secs                 (3600)
  --max-body-bytes <n>  max request body size in bytes                 (1048576)

Each request carries `Authorization: Bearer <tenant-token>`. The public side is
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
    let mut bind = "127.0.0.1:8080".to_string();
    // A fixed wire default, older than the node crate's rename: nodes and
    // gateways that rely on it must keep agreeing.
    let mut secret = "agent-standalone".to_string();
    let mut node_id: u64 = 100;
    let mut nodes: u64 = 3;
    let mut peer_hosts: BTreeMap<NodeId, String> = BTreeMap::new();
    let mut bind_host = "127.0.0.1".to_string();
    let mut advertise_host: Option<String> = None;
    let mut port_base: u16 = 7401;
    let mut auth_tokens: Option<PathBuf> = None;
    let mut kinds: Vec<KindId> = Vec::new();
    let mut limits = Limits::default();

    for pair in args.chunks(2) {
        let flag = pair[0].as_str();
        let value = pair
            .get(1)
            .ok_or_else(|| format!("{flag} requires a value"))?;
        match flag {
            "--bind" => bind = value.clone(),
            "--secret" => secret = value.clone(),
            "--node-id" => node_id = parse(flag, value)?,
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
            "--auth-tokens" => auth_tokens = Some(PathBuf::from(value)),
            "--kind" if value.is_empty() => return Err("--kind expects a kind name".to_string()),
            "--kind" => kinds.push(KindId::new(value.clone())),
            "--max-within-secs" => limits.max_within_secs = parse(flag, value)?,
            "--max-body-bytes" => limits.max_body_bytes = parse(flag, value)?,
            other => return Err(format!("unknown flag: {other}")),
        }
    }
    if (1..=nodes).contains(&node_id) {
        return Err(format!(
            "--node-id {node_id} collides with the voter roster 1..={nodes}: the gateway must \
             use a non-voting id outside it"
        ));
    }
    if kinds.is_empty() {
        // The default: the kinds `agent-node` hosts.
        kinds = vec![KindId::new("assistant"), KindId::new("worker")];
    }

    let tokens: Arc<dyn TokenVerifier> = match &auth_tokens {
        Some(path) => Arc::new(load_tokens(path)?),
        // The token is taken as the tenant, unverified, so the bind must be
        // loopback: an unauthenticated edge never faces the network (agent-gateway §8).
        None if !bind_is_loopback(&bind) => {
            return Err(format!(
                "--auth-tokens is required when --bind is {bind} (not loopback): an \
                 unauthenticated multi-tenant edge must not face the network"
            ));
        }
        None => {
            eprintln!(
                "WARNING: no --auth-tokens: the gateway is INSECURE; the bearer token is taken \
                 as the tenant, unverified. Loopback only; provide --auth-tokens to authenticate."
            );
            Arc::new(InsecureTokens)
        }
    };

    let node = NodeId::new(node_id);
    let system: TcpCluster = actor_runtime::join(JoinOptions {
        node,
        voters: nodes,
        peer_hosts,
        clients: BTreeMap::new(),
        bind_host,
        advertise_host,
        port_base,
        secret,
        codec: Codec::Json,
        events: Arc::new(MembershipLog(node)),
        // The gateway sits inside the cluster's trust boundary (agent-gateway §8).
        encryption: Encryption::PlaintextTrusted,
        // `Static` without a detector observes membership and never drives
        // it: a client has nothing to elect and nothing to down.
        membership: Box::new(|_| MembershipMode::Static { detector: None }),
    })
    .await?;
    eprintln!("[gateway {node}] joined the cluster (client of nodes 1..={nodes})");

    let gateway = agent_gateway::connect(system, &kinds, tokens, limits).await?;
    #[cfg(unix)]
    if let Some(path) = auth_tokens {
        tokio::spawn(reload_on_sighup(gateway.clone(), path));
    }

    let listener = tokio::net::TcpListener::bind(&bind)
        .await
        .map_err(|e| format!("bind {bind}: {e}"))?;
    eprintln!("gateway listening on {bind}");
    axum::serve(listener, agent_gateway::router(gateway.clone()))
        .with_graceful_shutdown(async move {
            actor_runtime::shutdown_signal().await;
            eprintln!("[gateway] shutdown signal received; draining");
            // Fail `/readyz` and give a load balancer time to notice before
            // the server stops accepting. A streamed prompt's submit dies with
            // the process, safely: its turn is journaled, and a re-submit
            // re-attaches (agent §4.3).
            gateway.drain();
            tokio::time::sleep(Duration::from_secs(3)).await;
        })
        .await
        .map_err(|e| format!("serve: {e}"))
}

fn parse<T: std::str::FromStr>(flag: &str, value: &str) -> Result<T, String>
where
    T::Err: std::fmt::Display,
{
    value.parse().map_err(|e| format!("{flag} {value}: {e}"))
}

fn load_tokens(path: &Path) -> Result<StaticTokens, String> {
    let text = std::fs::read_to_string(path)
        .map_err(|e| format!("read --auth-tokens {}: {e}", path.display()))?;
    StaticTokens::parse(&text).map_err(|e| format!("--auth-tokens {}: {e}", path.display()))
}

/// Swap in the re-read tokens file on each SIGHUP. A file that fails to load
/// keeps the current tokens, so a bad edit locks no tenant out.
#[cfg(unix)]
async fn reload_on_sighup(gateway: Arc<agent_gateway::Gateway<TcpCluster>>, path: PathBuf) {
    use tokio::signal::unix::SignalKind;
    use tokio::signal::unix::signal;
    let mut hup = match signal(SignalKind::hangup()) {
        Ok(hup) => hup,
        Err(e) => {
            eprintln!("[gateway] cannot install SIGHUP handler; token reload disabled: {e}");
            return;
        }
    };
    while hup.recv().await.is_some() {
        match load_tokens(&path) {
            Ok(tokens) => {
                gateway.reload_tokens(Arc::new(tokens));
                eprintln!("[gateway] reloaded --auth-tokens {}", path.display());
            }
            Err(e) => eprintln!("[gateway] reload failed, keeping the current tokens: {e}"),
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
