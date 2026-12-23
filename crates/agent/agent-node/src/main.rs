//! `agent-node`: one node of an agent cluster.
//!
//! `node` joins the cluster transport as a voter, hosts every agent kind as
//! entities under `--data`, and serves until SIGTERM or SIGINT. Its model is
//! the Anthropic Messages API and its sandbox the mechanism `--mechanism` names.
//! Clients reach it through `agent-gateway`, a cluster client the node admits
//! with `--client` (agent-gateway §4). `docs/standalone-deployment.md` is the
//! walkthrough.
//!
//! `audit` reads a stopped node's `--data` and prints what it holds and what
//! in it nothing points to. It deletes nothing.

mod http;

use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use actor::Codec;
use actor::Event;
use actor::EventSink;
use actor::NodeId;
use actor_cluster::DowningPolicy;
use actor_cluster::LeaderMode;
use actor_cluster::MembershipMode;
use actor_cluster::RaftConfig;
use actor_cluster::SwimConfig;
use actor_runtime::Encryption;
use actor_runtime::FileRaftStorage;
use actor_runtime::OsEntropy;
use actor_runtime::TcpCluster;
use actor_runtime::TokioClock;
use agent::AgentEvent;
use agent::AgentSystem;
use agent::AgentSystemConfig;
use agent::Budget;
use agent::EntityConfig;
use agent::Kind;
use agent::KindId;
use agent::Kinds;
use agent::ModelConfig;
use agent::SandboxConfig;
use agent::ToolDecl;
use agent_anthropic::AnthropicModel;
use agent_sandbox::Admission;
use agent_sandbox::AdmissionEvent;
use agent_sandbox::MicroVmConfig;
use agent_sandbox::TieredSandboxes;
use entity::EntityNode;

/// How long the node waits for the cluster before serving anyway: several
/// probe intervals and elections.
const CLUSTER_READY_TIMEOUT: Duration = Duration::from_secs(15);

/// Each agent kind's founding shard count (entity-storage §4), unless `--shards`
/// says otherwise. A shard's leader hosts its agents and so runs their
/// sandboxes, so a kind spreads over at most this many nodes, and with
/// leadership balanced (entity-storage §6) each node leads `shards / nodes` of
/// a kind's shards.
///
/// Derived here (hardware-envelope §3.6), not inherited. A shard costs one
/// leader-election group on each of its three replicas, and nothing is written
/// to that group's log. So a group costs a directory, a `term` file, and one
/// open log descriptor per replica; one fsync per replica per election; and
/// one heartbeat of about 100 bytes as JSON per follower every 250 ms, batched
/// with every other group's into one frame per peer, and a reply of about 70.
/// The alarm index the agents share is sharded as a kind is (entity-facets
/// §5.4), so 64 shards and two kinds are 192 groups, about 255 KB/s of beats
/// and replies for the whole cluster, near 0.07% of one node's 125 MB/s port
/// (I1). On a cluster of three every node replicates every shard and holds all
/// 192, and with a shard-map group for each of the three types and the control
/// group it keeps 196 logs open. That leaves too few of the 256 descriptors a
/// macOS shell allows by default, so the node raises its limit at its start
/// ([`raise_descriptor_limit`]).
/// The benefit is spread: at 64, each node of six leads 10 or 11 shards of a
/// kind, within 6% of an even share, and a node of 32 still leads two on
/// average. More shards buy little evenness at these sizes and cost
/// descriptors on small clusters; a larger cluster founds more, or splits
/// (entity-storage §7). The count is fixed at founding: every node passes the
/// same value for good. The ranges committed then place every name, so another
/// count moves nothing, and a higher one would add shards over ranges that are
/// taken.
const DEFAULT_SHARDS: usize = 64;

/// How often a node that leads more than its share of a kind's shards hands one
/// back (entity-storage §6). A handoff can cut a turn off, which the
/// agent's alarm resumes (agent §4.4), so a kind can be balanced where a machine,
/// whose session it would end, cannot. Ten seconds: a node that rejoins a
/// cluster of six gets its share of 64 shards, about 11, from five peers
/// handing off in parallel, under a minute after the view settles, which
/// itself takes three intervals.
const BALANCE_INTERVAL: Duration = Duration::from_secs(10);

/// The descriptors a node asks for, as its service unit does
/// (`deploy/systemd/agent-node.service`): the entity store keeps up to 65536
/// segment files open, beside the group logs, connections, and blobs.
const DESCRIPTORS: u64 = 131_072;

/// The cluster secret of a loopback cluster that names none. A fixed wire
/// default, older than the node crate's rename: nodes and gateways that rely on
/// it must keep agreeing. It is public, so it guards nothing.
const DEFAULT_SECRET: &str = "agent-standalone";

const USAGE: &str = "\
usage:
  agent-node node --id <n> [options]   run one cluster node
  agent-node audit [--data <dir>]      list what a stopped node's data
                                       directory holds, and what in it nothing
                                       points to; deletes nothing

node options (defaults in parentheses; every node must agree on all of them
but --id, --data, --bind-host, --container-cli, --firecracker, --kernel, and
--sandbox-memory):
  --id <n>             this node's id, 1..=--nodes        (required)
  --nodes <n>          roster size                        (3)
  --data <dir>         this node's data directory         (./agent-data)
  --bind-host <addr>   interface the transport binds; 0.0.0.0 in a container
                       (then --secret is required)        (127.0.0.1)
  --peer <id>=<host>   a node's reachable host; repeat for the whole roster,
                       this node included. Omit all of them for a single-host
                       loopback cluster.                  (all 127.0.0.1)
  --client <id>=<host> admit a non-voting cluster client (the gateway): an id
                       OUTSIDE 1..=--nodes, reachable at <host>. Repeatable.
  --port-base <p>      node/client i's transport port = p+i-1 (7401)
  --shards <n>         founding shards per agent kind; agents spread over at
                       most this many nodes. Fixed once the cluster has data.
                                                          (64)
  --model <id>         Anthropic model id                 (claude-sonnet-4-6)
  --secret <s>         cluster secret                     (agent-standalone)
  --api-url <url>      Messages API base                  (https://api.anthropic.com)
  --mechanism <m>      the Native tier's mechanism, REQUIRED, no default:
                         container | microvm    confined `shell`, durable workspace
                         none                   typed file tools, no shell
  --container-image <r>  image the commands run in, --mechanism container
                                                          (required there)
  --container-cli <c>  container CLI binary               (docker)
  --firecracker <path> firecracker executable, --mechanism microvm
                                                          (firecracker)
  --kernel <path>      vmlinux for --mechanism microvm    (required there)
  --base-image <path>  base machine image, ext4           (required there;
                       guest/machine-image/build.sh produces both assets)
  --sandbox-memory <MiB>  memory the node's live sandbox environments may
                       reserve, each its own bound: run_js 64, a container
                       512, a microVM 256         (half the machine's memory)

environment:
  ANTHROPIC_API_KEY    required by `node`";

#[tokio::main]
async fn main() {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let help = |arg: Option<&String>| arg.is_some_and(|a| a == "--help" || a == "-h");
    if args.is_empty() || help(args.first()) || help(args.get(1)) {
        println!("{USAGE}");
        return;
    }
    let result = match args.first().map(String::as_str) {
        Some("node") => node(&args[1..]).await,
        Some("audit") => audit(&args[1..]),
        other => Err(format!("unknown command: {}", other.unwrap_or_default())),
    };
    if let Err(message) = result {
        eprintln!("error: {message}\n\n{USAGE}");
        std::process::exit(1);
    }
}

/// Print what the data directory holds (entity-storage §5.1). The stores are
/// opened as a node opens them, so a running node's directory is refused by
/// its lock.
fn audit(args: &[String]) -> Result<(), String> {
    let data = match args {
        [] => PathBuf::from("./agent-data"),
        [flag, dir] if flag == "--data" => PathBuf::from(dir),
        _ => return Err("audit takes only --data <dir>".to_string()),
    };
    // The node's codec, which the stores are stamped with.
    let found = entity::store::audit_data(&data, Codec::Postcard)
        .map_err(|err| format!("cannot audit {}: {err}", data.display()))?;
    for (dir, store) in &found.stores {
        println!("{}", dir.display());
        println!(
            "  {} entities in {} bytes of segments, {} blobs in {} bytes",
            store.entities, store.segment_bytes, store.blobs, store.blob_bytes
        );
        println!(
            "  {} ids naming no files, {} bytes of manifest, fences, and seals",
            store.retired, store.overhead_bytes
        );
    }
    println!(
        "{}: {} files in {} bytes, caches a start rebuilds",
        data.join("facets").display(),
        found.cache_files,
        found.cache_bytes
    );
    let orphans: Vec<_> = found.orphans().collect();
    println!("{} orphans", orphans.len());
    for orphan in orphans {
        println!(
            "  {:?} {} ({} bytes)",
            orphan.kind,
            orphan.path.display(),
            orphan.bytes
        );
    }
    Ok(())
}

/// What `node`'s command line and environment say, checked.
struct NodeOptions {
    id: u64,
    nodes: u64,
    data: PathBuf,
    bind_host: String,
    peer_hosts: BTreeMap<NodeId, String>,
    clients: BTreeMap<NodeId, String>,
    port_base: u16,
    shards: usize,
    model_id: String,
    secret: String,
    api_url: String,
    api_key: String,
    mechanism: Mechanism,
    /// In MiB; half the machine's memory when absent.
    sandbox_memory: Option<u64>,
}

/// The `Native` tier's mechanism, with the assets only it uses.
#[derive(Debug, PartialEq)]
enum Mechanism {
    Container {
        image: String,
        cli: String,
    },
    MicroVm {
        base_image: String,
        kernel: String,
        firecracker: String,
    },
    None,
}

/// Read `node`'s options. A configuration that would start a node other than
/// the one its operator described is refused here, before anything is opened.
fn node_options(args: &[String], api_key: Option<String>) -> Result<NodeOptions, String> {
    let mut id = 0u64;
    let mut nodes = 3u64;
    let mut data = PathBuf::from("./agent-data");
    let mut bind_host = "127.0.0.1".to_string();
    let mut peer_hosts = BTreeMap::new();
    let mut clients = BTreeMap::new();
    let mut port_base = 7401u16;
    let mut shards = DEFAULT_SHARDS;
    let mut model_id = "claude-sonnet-4-6".to_string();
    let mut secret = DEFAULT_SECRET.to_string();
    let mut api_url = "https://api.anthropic.com".to_string();
    let mut mechanism = None;
    // The flags that belong to one mechanism, as given.
    let mut assets: BTreeMap<&str, String> = BTreeMap::new();
    let mut sandbox_memory = None;
    for pair in args.chunks(2) {
        let flag = pair[0].as_str();
        let value = pair
            .get(1)
            .ok_or_else(|| format!("{flag} requires a value"))?;
        let place = |hosts: &mut BTreeMap<NodeId, String>| {
            let (id, host) = value
                .split_once('=')
                .ok_or_else(|| format!("{flag} expects <id>=<host>, got {value}"))?;
            let id = NodeId::new(parse(&format!("{flag} <id>"), id)?);
            hosts.insert(id, host.to_string());
            Ok::<_, String>(())
        };
        match flag {
            "--id" => id = parse(flag, value)?,
            "--nodes" => nodes = parse(flag, value)?,
            "--data" => data = PathBuf::from(value),
            "--bind-host" => bind_host = value.clone(),
            "--peer" => place(&mut peer_hosts)?,
            "--client" => place(&mut clients)?,
            "--port-base" => port_base = parse(flag, value)?,
            "--shards" => shards = parse(flag, value)?,
            "--model" => model_id = value.clone(),
            "--secret" => secret = value.clone(),
            "--api-url" => api_url = value.clone(),
            "--mechanism" => mechanism = Some(value.as_str()),
            "--container-image" | "--container-cli" | "--firecracker" | "--kernel"
            | "--base-image" => drop(assets.insert(flag, value.clone())),
            "--sandbox-memory" => sandbox_memory = Some(parse::<u64>(flag, value)?),
            other => return Err(format!("unknown flag: {other}")),
        }
    }
    if id == 0 {
        return Err("--id is required".to_string());
    }
    if id > nodes {
        return Err(format!("--id must be in 1..={nodes}, got {id}"));
    }
    if shards == 0 {
        return Err("--shards must be at least 1".to_string());
    }
    // A voter left out would be dialed at loopback, this node's own advertised
    // address included, and one outside the roster would never be dialed.
    let roster: Vec<NodeId> = (1..=nodes).map(NodeId::new).collect();
    if !peer_hosts.is_empty() && !peer_hosts.keys().eq(&roster) {
        return Err(format!(
            "--peer must name every node in 1..={nodes}, this one included, and no other"
        ));
    }
    if secret.is_empty() {
        return Err("--secret is empty".to_string());
    }
    if secret == DEFAULT_SECRET && !is_loopback(&bind_host) {
        return Err(format!(
            "--bind-host {bind_host} needs a --secret of its own: the default is public, and \
             whoever presents it joins the cluster"
        ));
    }
    let api_key = api_key
        .filter(|key| !key.trim().is_empty())
        .ok_or("ANTHROPIC_API_KEY is not set; the node needs it for the model seam")?;
    Ok(NodeOptions {
        id,
        nodes,
        data,
        bind_host,
        peer_hosts,
        clients,
        port_base,
        shards,
        model_id,
        secret,
        api_url,
        api_key,
        mechanism: read_mechanism(mechanism, assets)?,
        sandbox_memory,
    })
}

/// The mechanism `name` with its assets. A flag of another mechanism is an
/// error, not ignored: it would change nothing while looking like it did.
fn read_mechanism(
    name: Option<&str>,
    mut assets: BTreeMap<&str, String>,
) -> Result<Mechanism, String> {
    let microvm_assets = "--mechanism microvm requires --kernel and --base-image \
                          (guest/machine-image/build.sh produces both)";
    let mechanism = match name {
        Some("container") => Mechanism::Container {
            image: assets
                .remove("--container-image")
                .ok_or("--mechanism container requires --container-image")?,
            cli: assets
                .remove("--container-cli")
                .unwrap_or_else(|| "docker".to_string()),
        },
        Some("microvm") => Mechanism::MicroVm {
            base_image: assets.remove("--base-image").ok_or(microvm_assets)?,
            kernel: assets.remove("--kernel").ok_or(microvm_assets)?,
            firecracker: assets
                .remove("--firecracker")
                .unwrap_or_else(|| "firecracker".to_string()),
        },
        Some("none") => Mechanism::None,
        Some(other) => {
            return Err(format!(
                "--mechanism must be `container`, `microvm`, or `none`, got {other}"
            ));
        }
        // No default: a deployment names its confinement grade.
        None => {
            return Err(
                "--mechanism is required: `container` or `microvm` (confined shell, durable \
                 workspace), or `none` (typed file tools, no shell)"
                    .to_string(),
            );
        }
    };
    match assets.keys().next() {
        Some(flag) => Err(format!(
            "{flag} does not apply to --mechanism {}",
            name.unwrap_or_default()
        )),
        None => Ok(mechanism),
    }
}

fn is_loopback(host: &str) -> bool {
    let ip = host.parse::<std::net::IpAddr>();
    host == "localhost" || ip.is_ok_and(|ip| ip.is_loopback())
}

/// Raise this process's descriptor limit to [`DESCRIPTORS`], or as near as the
/// system allows, and return where it stands. A file the node cannot open for
/// want of a descriptor can cost it a store for good (actor-cluster §5.4.3).
fn raise_descriptor_limit() -> Option<u64> {
    use rustix::process::Resource;
    use rustix::process::getrlimit;
    use rustix::process::setrlimit;
    // The second is macOS's `OPEN_MAX`, which it can refuse to exceed whatever
    // the hard limit says.
    for wanted in [DESCRIPTORS, 10_240] {
        let mut limit = getrlimit(Resource::Nofile);
        let allowed = limit.maximum.map_or(wanted, |hard| hard.min(wanted));
        if limit.current.is_none_or(|soft| soft >= allowed) {
            break;
        }
        limit.current = Some(allowed);
        if setrlimit(Resource::Nofile, limit).is_ok() {
            break;
        }
    }
    getrlimit(Resource::Nofile).current
}

/// Run one node until SIGTERM or SIGINT, then stop gracefully.
async fn node(args: &[String]) -> Result<(), String> {
    let NodeOptions {
        id,
        nodes,
        data,
        bind_host,
        peer_hosts,
        clients,
        port_base,
        shards,
        model_id,
        secret,
        api_url,
        api_key,
        mechanism,
        sandbox_memory,
    } = node_options(args, std::env::var("ANTHROPIC_API_KEY").ok())?;
    let descriptors = raise_descriptor_limit();
    // The sandbox provider, and the image its kinds' sandbox config names. Every
    // mechanism keeps the workspace in the agent entity (entity-facets §5.1); the
    // shell-capable ones add `run_js` on QuickJS (agent-sandbox §5.2).
    let (sandboxes, sandbox_config) = match mechanism {
        Mechanism::Container { image, cli } => {
            let sandboxes = TieredSandboxes::new().container(cli, data.join("containers"));
            (sandboxes.quickjs(), Some(SandboxConfig::image(image)))
        }
        Mechanism::MicroVm {
            base_image,
            kernel,
            firecracker,
        } => {
            // The base image is the sandbox config's image, so the kind digest covers it.
            // The kernel is a node-local asset, and it does not.
            // Two roots ready per image, on the data directory's disk: a pair
            // of activations that arrive together boots without a copy.
            let config = MicroVmConfig::new(firecracker, kernel, data.join("roots")).warm_roots(2);
            let sandboxes = TieredSandboxes::new().microvm(config);
            (sandboxes.quickjs(), Some(SandboxConfig::image(base_image)))
        }
        Mechanism::None => (TieredSandboxes::new(), None),
    };

    let node = NodeId::new(id);
    if let Some(limit) = descriptors.filter(|limit| *limit < DESCRIPTORS) {
        eprintln!("[{node}] descriptor limit {limit}, under the {DESCRIPTORS} a node asks for");
    }
    let events: Arc<dyn EventSink> = Arc::new(StderrEvents(node));
    // The node's bound on live environments (agent-sandbox §4.3).
    let sandbox_memory = match sandbox_memory {
        Some(mib) => mib,
        None => default_sandbox_memory()?,
    };
    let admission = Admission::reporting(sandbox_memory, node, Arc::clone(&events));
    let sandboxes = sandboxes.admission(admission);
    let warming = sandbox_config.as_ref().map(|config| sandboxes.warm(config));
    let raft_dir = data.join("raft");
    let system: TcpCluster = actor_runtime::start(actor_runtime::NodeConfig {
        node,
        voters: nodes,
        peer_hosts,
        clients,
        bind_host,
        advertise_host: None,
        port_base,
        cluster_secret: secret,
        // Binary, not JSON: JSON writes a byte string as an array of numbers,
        // about 3.6 bytes a byte, and every replicated byte crosses the uplink
        // R-1 times (hardware-envelope §4). The audit opens the stores under
        // the same codec, which each store stamps (entity-storage §3.2).
        codec: Codec::Postcard,
        events,
        // Plaintext: the cluster secret crosses the wire in the handshake, so
        // whoever can watch this traffic can join. A deployment on untrusted
        // links provisions certificates and names `Encryption::MutualTls`.
        encryption: Encryption::PlaintextTrusted,
        // The entities' shards elect their leaders through Raft, which only
        // leader-based membership runs. Its log is on disk, so a restarted
        // node keeps its term and vote.
        membership: Box::new(move |roster| {
            let mut raft = RaftConfig::new(roster.to_vec());
            raft.storage = FileRaftStorage::factory(raft_dir);
            MembershipMode::Leader(LeaderMode {
                swim: SwimConfig::default(),
                raft,
                downing: DowningPolicy::Conservative,
            })
        }),
    })
    .await?;

    let model = AnthropicModel::new(
        Arc::new(http::OriginPost(agent_http::Origin::parse(&api_url)?)),
        api_key,
        TokioClock,
        Arc::new(OsEntropy),
    );
    // Every entity type is hosted through `entity_node`, so the handoff at the
    // stop covers them all.
    let entity_node = EntityNode::durable(system.clone(), &data);
    let kinds = kinds(&model_id, &sandboxes, sandbox_config, shards);
    let _agent_system = AgentSystem::builder(system.clone(), &kinds)
        .entity_node(entity_node.clone())
        .config(AgentSystemConfig {
            // Sized for real model calls and multi-step tool runs.
            prompt_timeout: Duration::from_secs(600),
            tool_timeout: Duration::from_secs(120),
            ..AgentSystemConfig::default()
        })
        .host_all(Arc::new(model), Some(Arc::new(sandboxes)))
        .build();

    eprintln!(
        "[{node}] joined (voter {id}/{nodes}), data {}, model {model_id}, \
         {sandbox_memory} MiB for sandboxes",
        data.display()
    );
    // The image pulled, or the microVM's roots copied, ahead of the first
    // activation (agent-sandbox §4.2). A failure costs only that warmth.
    if let Some(warming) = warming {
        tokio::spawn(async move {
            match warming.await {
                Ok(()) => eprintln!("[{node}] sandbox image warm"),
                Err(e) => eprintln!("[{node}] sandbox image not warmed: {e}"),
            }
        });
    }
    actor_runtime::wait_for_cluster(&system, CLUSTER_READY_TIMEOUT).await;
    eprintln!("[{node}] hosting entities; the public entry is agent-gateway (a cluster client).");
    actor_runtime::stop_signal().await;
    // Hand off every shard this node leads before stopping (entity-storage §5.2).
    actor_runtime::stop(&system, entity_node.transfer_all_leadership()).await;
    Ok(())
}

/// Half the machine's memory, in MiB: the sandboxes are a node's dominant
/// use of memory, and the other half holds the runtime, the entities, and the
/// page cache of the journal and the workspaces (hardware-envelope §1, §3.2).
/// On the envelope's 128 GiB that is 256 microVMs or 128 containers, against
/// tens to a hundred cores: an agent's environment idles through its model
/// calls (hardware-envelope I4), so that much oversubscription of the cores
/// is what holding them costs.
fn default_sandbox_memory() -> Result<u64, String> {
    let fail = || "cannot read this machine's memory; give --sandbox-memory <MiB>".to_string();
    let bytes = if cfg!(target_os = "linux") {
        let meminfo = std::fs::read_to_string("/proc/meminfo").map_err(|_| fail())?;
        let line = meminfo.lines().find(|line| line.starts_with("MemTotal:"));
        let kib = line.and_then(|line| line.split_whitespace().nth(1));
        kib.and_then(|kib| kib.parse::<u64>().ok())
            .ok_or_else(fail)?
            * 1024
    } else {
        let output = std::process::Command::new("sysctl")
            .args(["-n", "hw.memsize"])
            .output()
            .map_err(|_| fail())?;
        let said = String::from_utf8_lossy(&output.stdout);
        said.trim().parse::<u64>().map_err(|_| fail())?
    };
    Ok(bytes / 2 / (1024 * 1024))
}

fn parse<T: std::str::FromStr>(flag: &str, value: &str) -> Result<T, String>
where
    T::Err: std::fmt::Display,
{
    value.parse().map_err(|e| format!("{flag} {value}: {e}"))
}

/// The kinds every node registers. An agent pins its kind's digest, so every
/// node must register the same definitions (agent §6.2): hence the same
/// `--model` and sandbox flags cluster-wide, and the same `--shards`, since a
/// name must hash to the same shard everywhere. The sandboxed tools are the
/// provider's own declarations, so a kind cannot declare an environment the
/// node lacks.
fn kinds(
    model: &str,
    sandboxes: &TieredSandboxes,
    sandbox_config: Option<SandboxConfig>,
    shards: usize,
) -> Kinds {
    let guidance = if sandboxes.has_shell() {
        "Use the `shell` tool for anything you need to inspect, compute, or build; it runs in \
         your agent's private workspace directory, which persists across your turns. To \
         create, read, or edit a file you can also use the typed file tools (`read_file`, \
         `write_file`, `edit_file`, `list_dir`, `remove_path`) directly, without a shell \
         command. To run JavaScript, use the `run_js` tool (hermetic QuickJS, no runtime \
         needed) rather than a `node` binary through `shell`."
    } else {
        "Use the typed file tools (`read_file`, `write_file`, `edit_file`, `list_dir`, `remove_path`) to work \
         with files in your agent's private workspace, which persists across your turns. \
         There is no shell in this environment."
    };
    let mut tools: Vec<ToolDecl> = agent::file_tools();
    tools.extend(sandboxes.tools());
    let kind = |system_prompt: String, budget: Budget| {
        let kind = Kind::new(system_prompt).model(ModelConfig {
            id: model.to_string(),
            max_tokens: 4096,
        });
        let kind = tools.iter().cloned().fold(kind, Kind::declare);
        let kind = match &sandbox_config {
            Some(sandbox_config) => kind.sandbox(sandbox_config.clone()),
            None => kind,
        };
        kind.budget(budget).entity(EntityConfig {
            shards,
            balance_interval: BALANCE_INTERVAL,
            ..EntityConfig::default()
        })
    };
    let assistant = kind(
        format!(
            "You are the assistant agent of a small local cluster. {guidance} You may \
             delegate a self-contained subtask to the `worker` kind with the `delegate` tool."
        ),
        Budget::new(200_000, 50),
    );
    let worker = kind(
        format!(
            "You are a worker agent. Complete the task you were delegated, then reply with a \
             concise result. {guidance}"
        ),
        Budget::new(100_000, 25),
    );
    Kinds::new()
        .register(
            KindId::new("assistant"),
            assistant.delegates_to([KindId::new("worker")]),
        )
        .register(KindId::new("worker"), worker)
}

/// The node's events on stderr: every agent event (agent §9.4), every change
/// to its sandbox bound (agent-sandbox §4.3), and every membership
/// transition. The rest of the event stream is dispatch noise.
struct StderrEvents(NodeId);

impl EventSink for StderrEvents {
    fn emit(&self, event: Event) {
        if let Some(event) = event.as_app::<AgentEvent>() {
            eprintln!("[{}] {event:?}", self.0);
        } else if let Some(event) = event.as_app::<AdmissionEvent>() {
            eprintln!("[{}] {event:?}", self.0);
        } else if event.is_membership() {
            eprintln!("[{}] {event:?}", self.0);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The options of `flags`, a command line without its quoting, after an id
    /// and `--mechanism none` unless it names one.
    fn options(flags: &str) -> Result<NodeOptions, String> {
        let mut args = vec!["--id", "1"];
        if !flags.contains("--mechanism") {
            args.extend(["--mechanism", "none"]);
        }
        args.extend(flags.split_whitespace());
        let args: Vec<String> = args.into_iter().map(String::from).collect();
        node_options(&args, Some("sk-test".into()))
    }

    fn refused(flags: &str, why: &str) {
        match options(flags) {
            Ok(_) => panic!("{flags}: accepted"),
            Err(e) => assert!(e.contains(why), "{flags}: {e}"),
        }
    }

    #[test]
    fn a_roster_is_named_whole_or_not_at_all() {
        assert!(options("").unwrap().peer_hosts.is_empty());
        let whole = options("--peer 1=a --peer 2=b --peer 3=c").unwrap();
        assert_eq!(whole.peer_hosts.len(), 3);
        refused("--peer 1=a --peer 2=b", "every node");
        refused("--peer 2=b --peer 3=c", "this one included");
        refused("--peer 1=a --peer 2=b --peer 3=c --peer 4=d", "no other");
        refused("--nodes 0", "--id must be in");
    }

    #[test]
    fn the_public_secret_stays_on_loopback() {
        for host in ["127.0.0.1", "::1", "localhost"] {
            assert!(options(&format!("--bind-host {host}")).is_ok(), "{host}");
        }
        for host in ["0.0.0.0", "10.0.0.1", "::", "node-1"] {
            refused(&format!("--bind-host {host}"), "needs a --secret");
            assert!(options(&format!("--bind-host {host} --secret s")).is_ok());
        }
    }

    #[test]
    fn an_empty_credential_is_refused() {
        let args = ["--id", "1", "--mechanism", "none", "--secret", ""].map(String::from);
        let key = || Some("sk-test".to_string());
        assert!(node_options(&args, key()).is_err_and(|e| e.contains("--secret is empty")));
        assert!(node_options(&args[..4], key()).is_ok());
        for key in [None, Some(String::new()), Some(" ".to_string())] {
            let refused = node_options(&args[..4], key);
            assert!(refused.is_err_and(|e| e.contains("ANTHROPIC_API_KEY")));
        }
    }

    #[test]
    fn a_flag_of_another_mechanism_is_refused() {
        let container = "--mechanism container --container-image i";
        assert_eq!(
            options(container).unwrap().mechanism,
            Mechanism::Container {
                image: "i".into(),
                cli: "docker".into()
            }
        );
        let microvm = "--mechanism microvm --kernel k --base-image b";
        assert!(options(&format!("{microvm} --firecracker f")).is_ok());
        for flag in ["--firecracker", "--kernel", "--base-image"] {
            refused(&format!("{container} {flag} x"), flag);
            refused(&format!("--mechanism none {flag} x"), flag);
        }
        for flag in ["--container-image", "--container-cli"] {
            refused(&format!("{microvm} {flag} x"), flag);
            refused(&format!("--mechanism none {flag} x"), flag);
        }
        refused("--mechanism container", "requires --container-image");
        refused("--mechanism microvm --kernel k", "requires --kernel and");
        refused("--mechanism vm", "must be");
    }

    /// The registry a node hosts, in which only the assistant delegates.
    #[test]
    fn the_kinds_are_the_assistant_and_its_worker() {
        let kinds = kinds("m", &TieredSandboxes::new(), None, 4);
        let kind = |name| kinds.get(&KindId::new(name)).unwrap();
        assert_eq!(kind("assistant").delegates, [KindId::new("worker")]);
        assert!(kind("worker").delegates.is_empty());
        for name in ["assistant", "worker"] {
            assert_eq!(kind(name).entity.shards, 4);
            assert!(kind(name).tools.iter().count() > 0);
        }
    }

    /// The groups of [`DEFAULT_SHARDS`] and the sockets beside them do not fit
    /// under a macOS shell's 256.
    #[test]
    fn a_low_descriptor_limit_is_raised() {
        use rustix::process::Resource;
        let mut limit = rustix::process::getrlimit(Resource::Nofile);
        limit.current = Some(256);
        rustix::process::setrlimit(Resource::Nofile, limit).unwrap();
        let raised = raise_descriptor_limit().unwrap_or(u64::MAX);
        let hard = limit.maximum.unwrap_or(u64::MAX);
        assert!(raised >= hard.min(10_240), "{raised} of {hard}");
    }
}
