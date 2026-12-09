//! `agent-standalone`: one node of an agent cluster.
//!
//! `node` joins the cluster transport as a voter, hosts every agent kind and
//! the tenancy directory as entities under `--data`, and serves until SIGTERM
//! or SIGINT. Its model is the Anthropic Messages API and its sandbox the mode
//! `--sandbox` names. It has no client-facing listener: the public edge is
//! `agent-gateway`, a cluster client the node admits with `--client`
//! (edge §4.1). `docs/standalone-deployment.md` is the walkthrough.

mod http;

use std::collections::BTreeMap;
use std::path::Path;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use actor_cluster::DowningPolicy;
use actor_cluster::LeaderMode;
use actor_cluster::MembershipMode;
use actor_cluster::RaftConfig;
use actor_cluster::SwimConfig;
use actor_core::Codec;
use actor_core::Event;
use actor_core::EventSink;
use actor_core::NodeId;
use actor_runtime::Encryption;
use actor_runtime::FileRaftWAL;
use actor_runtime::JoinOptions;
use actor_runtime::OsEntropy;
use actor_runtime::TcpCluster;
use actor_runtime::TokioClock;
use agent::AgentEvent;
use agent::Budget;
use agent::EntityConfig;
use agent::EntityStoreFactory;
use agent::Harness;
use agent::HarnessConfig;
use agent::Kind;
use agent::Kinds;
use agent::ModelParams;
use agent::SandboxProfile;
use agent::ToolDecl;
use agent_anthropic::AnthropicModel;
use agent_sandbox::FirecrackerConfig;
use agent_sandbox::TieredSandboxes;
use entity::Entities;
use entity::cluster::EntityNode;
use tenancy::Directory;

const USAGE: &str = "\
usage:
  agent-standalone node --id <n> [options]   run one cluster node (silo)

node options (defaults in parentheses; every node must agree on all of them):
  --id <n>             this node's id, 1..=--nodes        (required)
  --nodes <n>          roster size                        (3)
  --data <dir>         this node's data directory         (./agent-data)
  --bind-host <addr>   interface the transport binds; 0.0.0.0 in a container
                                                          (127.0.0.1)
  --peer <id>=<host>   a node's reachable host; repeat for the roster. Omit for
                       a single-host loopback cluster.    (all 127.0.0.1)
  --client <id>=<host> admit a non-voting cluster client (the gateway): an id
                       OUTSIDE 1..=--nodes, reachable at <host>. Repeatable.
  --port-base <p>      node/client i's transport port = p+i-1 (7401)
  --model <id>         Anthropic model id                 (claude-sonnet-4-6)
  --secret <s>         cluster secret                     (agent-standalone)
  --api-url <url>      Messages API base                  (https://api.anthropic.com)
  --sandbox <mode>     sandbox provider, REQUIRED, no default:
                         docker | firecracker   confined `shell`, durable workspace
                         durable                typed file tools, no shell
  --sandbox-image <r>  container image for --sandbox docker (required there)
  --container-cli <c>  container CLI binary               (docker)
  --fc-binary <path>   firecracker executable, --sandbox firecracker (firecracker)
  --fc-kernel <path>   vmlinux for --sandbox firecracker  (required there)
  --fc-rootfs <path>   base rootfs ext4 with /sbin/fc-agent (required there;
                       guest/fc-rootfs/build.sh produces both assets)

environment:
  ANTHROPIC_API_KEY    required by `node`";

#[tokio::main]
async fn main() {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let result = match args.first().map(String::as_str) {
        Some("node") => node(&args[1..]).await,
        Some("--help") | Some("-h") | None => {
            println!("{USAGE}");
            return;
        }
        Some(other) => Err(format!("unknown command: {other}")),
    };
    if let Err(message) = result {
        eprintln!("error: {message}\n\n{USAGE}");
        std::process::exit(1);
    }
}

/// Run one node until SIGTERM or SIGINT, then stop gracefully.
async fn node(args: &[String]) -> Result<(), String> {
    let mut id = 0u64;
    let mut nodes = 3u64;
    let mut data = PathBuf::from("./agent-data");
    let mut bind_host = "127.0.0.1".to_string();
    let mut peer_hosts = BTreeMap::new();
    let mut clients = BTreeMap::new();
    let mut port_base = 7401u16;
    let mut model_id = "claude-sonnet-4-6".to_string();
    let mut secret = "agent-standalone".to_string();
    let mut api_url = "https://api.anthropic.com".to_string();
    let mut sandbox = None;
    let mut sandbox_image = None;
    let mut container_cli = "docker".to_string();
    let mut fc_binary = "firecracker".to_string();
    let mut fc_kernel = None;
    let mut fc_rootfs = None;
    for pair in args.chunks(2) {
        let flag = pair[0].as_str();
        let value = pair
            .get(1)
            .ok_or_else(|| format!("{flag} requires a value"))?;
        let place = |hosts: &mut BTreeMap<u64, String>| {
            let (id, host) = value
                .split_once('=')
                .ok_or_else(|| format!("{flag} expects <id>=<host>, got {value}"))?;
            hosts.insert(parse(&format!("{flag} <id>"), id)?, host.to_string());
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
            "--model" => model_id = value.clone(),
            "--secret" => secret = value.clone(),
            "--api-url" => api_url = value.clone(),
            "--sandbox" => match value.as_str() {
                "docker" | "firecracker" | "durable" => sandbox = Some(value.as_str()),
                other => {
                    return Err(format!(
                        "--sandbox must be `docker`, `firecracker`, or `durable`, got {other}"
                    ));
                }
            },
            "--sandbox-image" => sandbox_image = Some(value),
            "--container-cli" => container_cli = value.clone(),
            "--fc-binary" => fc_binary = value.clone(),
            "--fc-kernel" => fc_kernel = Some(value),
            "--fc-rootfs" => fc_rootfs = Some(value),
            other => return Err(format!("unknown flag: {other}")),
        }
    }
    if id == 0 {
        return Err("--id is required".to_string());
    }
    // The sandbox provider, and the profile image its kinds run under. Every
    // mode keeps the workspace in the session entity (facets §5.1); the
    // shell-capable ones add `run_js` on QuickJS (sandbox §5.2). A flag for
    // another mode is an error, not ignored: it would change nothing while
    // looking like it did.
    let fc_assets = "--sandbox firecracker requires --fc-kernel and --fc-rootfs \
                     (guest/fc-rootfs/build.sh produces both)";
    let sandbox = match sandbox {
        Some("docker") => {
            if fc_kernel.is_some() || fc_rootfs.is_some() {
                return Err("--fc-kernel/--fc-rootfs apply only to --sandbox firecracker".into());
            }
            let image = sandbox_image.ok_or("--sandbox docker requires --sandbox-image")?;
            let sandboxes = TieredSandboxes::new().with_container_cli(container_cli);
            Some((sandboxes.with_quickjs(), Some(SandboxProfile::image(image))))
        }
        Some("firecracker") => {
            if sandbox_image.is_some() {
                return Err("--sandbox-image applies only to --sandbox docker".into());
            }
            // The rootfs is the profile image, so the kind digest covers it.
            // The kernel is a node-local asset, and it does not.
            let config = FirecrackerConfig::new(fc_binary, fc_kernel.ok_or(fc_assets)?);
            let rootfs = fc_rootfs.ok_or(fc_assets)?;
            let sandboxes = TieredSandboxes::new().with_firecracker(config);
            Some((
                sandboxes.with_quickjs(),
                Some(SandboxProfile::image(rootfs)),
            ))
        }
        Some(_) => {
            if sandbox_image.is_some() || fc_kernel.is_some() || fc_rootfs.is_some() {
                return Err(
                    "--sandbox durable takes no --sandbox-image/--fc-kernel/--fc-rootfs".into(),
                );
            }
            Some((TieredSandboxes::new(), None))
        }
        None => None,
    };
    let api_key = std::env::var("ANTHROPIC_API_KEY")
        .map_err(|_| "ANTHROPIC_API_KEY is not set; the node needs it for the model seam")?;
    if id > nodes {
        return Err(format!("--id must be in 1..={nodes}, got {id}"));
    }
    // No default: a deployment names its confinement grade.
    let (sandboxes, profile) = sandbox.ok_or(
        "--sandbox is required: `docker` or `firecracker` (confined shell, durable \
         workspace), or `durable` (typed file tools, no shell)",
    )?;

    let node = NodeId::new(id);
    let raft_dir = data.join("raft");
    let system: TcpCluster = actor_runtime::join(JoinOptions {
        node: id,
        voters: nodes,
        peer_hosts,
        clients,
        bind_host,
        advertise_host: None,
        port_base,
        secret,
        // The entity store stamps its codec and refuses to open under another
        // (storage §3.2): changing this strands every data directory.
        codec: Codec::Json,
        events: Arc::new(StderrEvents(node)),
        // Plaintext: the cluster secret crosses the wire in the handshake, so
        // whoever can watch this traffic can join. A deployment on untrusted
        // links provisions certificates and names `Encryption::MutualTls`.
        encryption: Encryption::PlaintextTrusted,
        // The entities' shards elect their leaders through Raft, which only
        // leader-based membership runs. Its log is on disk, so a restarted
        // node keeps its term and vote.
        membership: Box::new(move |roster| {
            let mut raft = RaftConfig::new(roster.to_vec());
            raft.storage = FileRaftWAL::factory(raft_dir);
            MembershipMode::Leader(LeaderMode {
                swim: SwimConfig::default(),
                raft,
                downing: DowningPolicy::Conservative,
            })
        }),
    })
    .await?;

    let model = AnthropicModel::new(
        Arc::new(http::HttpsPost(agent_http::Origin::parse(&api_url)?)),
        api_key,
        TokioClock,
        Arc::new(OsEntropy),
    );
    // Every entity type is hosted through `entity_node`, so the handoff at the
    // stop covers them all.
    let (entity_node, entity_store) = EntityNode::durable(system.clone(), &data);
    let kinds = kinds(&model_id, &sandboxes, profile, &data, entity_store.clone());
    let _harness = Harness::builder(system.clone(), &kinds)
        .entity_node(entity_node.clone())
        .config(HarnessConfig {
            // Sized for real model calls and multi-step tool runs.
            submit_deadline: Duration::from_secs(600),
            tool_timeout: Duration::from_secs(120),
            ..HarnessConfig::default()
        })
        .host_all(Arc::new(model), Arc::new(sandboxes))
        .build();
    let _directory: Entities<Directory<TcpCluster>> = entity_node.entities(EntityConfig {
        entity_store: Some(entity_store),
        ..EntityConfig::default()
    });

    eprintln!(
        "[{node}] joined (voter {id}/{nodes}), data {}, model {model_id}",
        data.display()
    );
    actor_runtime::wait_for_cluster(&system, nodes as usize, Duration::from_secs(15)).await;
    eprintln!(
        "[{node}] hosting entities; the public edge is agent-gateway (a cluster client). \
         No client-facing listener on this node."
    );
    actor_runtime::shutdown_signal().await;
    // Hand off every shard this node leads before leaving (storage §6.3).
    actor_runtime::depart(&system, entity_node.hand_off_leadership()).await;
    Ok(())
}

fn parse<T: std::str::FromStr>(flag: &str, value: &str) -> Result<T, String>
where
    T::Err: std::fmt::Display,
{
    value.parse().map_err(|e| format!("{flag} {value}: {e}"))
}

/// The kinds every node registers. A session pins its kind's digest, so every
/// node must register the same definitions (agent §6.2): hence the same
/// `--model` and sandbox flags cluster-wide. The tools are the provider's own
/// declarations, so a kind cannot declare an environment the node lacks.
fn kinds(
    model: &str,
    sandboxes: &TieredSandboxes,
    profile: Option<SandboxProfile>,
    data: &Path,
    entity_store: EntityStoreFactory,
) -> Kinds {
    let guidance = if sandboxes.has_shell() {
        "Use the `shell` tool for anything you need to inspect, compute, or build; it runs in \
         your session's private workspace directory, which persists across your turns. To \
         create, read, or edit a file you can also use the typed file tools (`read_file`, \
         `write_file`, `edit_file`, `list_dir`, `remove`) directly, without spinning up a \
         container. To run \
         JavaScript, use the `run_js` tool (hermetic QuickJS, no runtime needed) rather than a \
         `node` binary through `shell`."
    } else {
        "Use the typed file tools (`read_file`, `write_file`, `edit_file`, `list_dir`, `remove`) to work \
         with files in your session's private workspace, which persists across your turns. \
         There is no shell in this environment."
    };
    let tools: Vec<ToolDecl> = sandboxes.tools();
    let kind = |system_prompt: String, budget: Budget| {
        let kind = Kind::new(system_prompt).model(ModelParams {
            model: model.to_string(),
            max_tokens: 4096,
        });
        let kind = tools.iter().cloned().fold(kind, Kind::declare);
        let kind = match &profile {
            Some(profile) => kind.sandbox(profile.clone()),
            None => kind,
        };
        // Without a store a session's journal is in memory and dies with the
        // process: the Raft log carries elections and the shard map, never
        // the records.
        kind.budget(budget).entity(EntityConfig {
            entity_store: Some(entity_store.clone()),
            data_dir: Some(data.join("workspaces")),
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
        .register("assistant", assistant.delegates_to(&["worker"]))
        .register("worker", worker)
}

/// The node's events on stderr: every agent event (agent §10.1) and every
/// membership transition. The rest of the event stream is dispatch noise.
struct StderrEvents(NodeId);

impl EventSink for StderrEvents {
    fn emit(&self, event: Event) {
        if let Some(event) = event.as_app::<AgentEvent>() {
            eprintln!("[{}] {event:?}", self.0);
        } else if event.is_membership() {
            eprintln!("[{}] {event:?}", self.0);
        }
    }
}
