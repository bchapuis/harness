//! One node of the deployment: a cluster member that hosts machine entities
//! and runs their machines.
//!
//! A node serves no client. A front door is a process of its own
//! (`machine-gateway`), which the node admits as a cluster client, and whose
//! channels reach this node's guests through the relay the node serves
//! (machine §3.5).

use std::collections::BTreeMap;
use std::net::SocketAddr;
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
use actor_runtime::TcpCluster;
use entity::Entities;
use entity::EntityConfig;
use entity::EntityName;
use entity::cluster::EntityNode;
use machine_core::EgressConfig;
use machine_core::MACHINE_TYPE;
use machine_core::Machine;
use machine_core::MachineRuntimeProvider;
use machine_core::fake::FakeRuntimeProvider;
use machine_core::hosted;
use machine_core::relay;
use machine_host::GuestError;
use machine_host::MachineHost;

pub type NodeMachine = Machine<TcpCluster>;

/// What a node holds its machines with.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum MachineKind {
    /// No machine at all: a task that writes the workspace, for durability
    /// alone.
    Fake,
    Firecracker,
    Docker,
}

/// What `node` takes from the command line.
#[derive(Clone, Debug)]
pub struct NodeOptions {
    /// `1..=nodes`.
    pub id: u64,
    /// The roster's size, the same on every node.
    pub nodes: u64,
    /// This node's own journal, images, and workspaces.
    pub data: PathBuf,
    pub bind_host: String,
    /// Each peer's host, by id.
    pub peer_hosts: BTreeMap<NodeId, String>,
    /// Where the admin socket listens, if it does.
    pub admin: Option<String>,
    /// Node `i`'s transport port is `port_base + i - 1`.
    pub port_base: u16,
    pub secret: String,
    /// The same on every node: a name must hash to the same shard.
    pub shards: usize,
    /// Required: nobody gets the fake machine by not saying.
    pub machine: Option<MachineKind>,
    pub fc_binary: String,
    pub fc_kernel: String,
    pub docker_cli: String,
    pub docker_image: String,
    /// The front doors this node admits as cluster clients, by id and host.
    pub clients: BTreeMap<NodeId, String>,
    /// Node `i`'s relay port is `relay_base + i - 1`.
    pub relay_base: u16,
    pub egress: Option<EgressConfig>,
}

impl Default for NodeOptions {
    fn default() -> Self {
        NodeOptions {
            id: 0,
            nodes: 3,
            data: PathBuf::from("./machine-data"),
            bind_host: "127.0.0.1".to_string(),
            peer_hosts: BTreeMap::new(),
            admin: None,
            port_base: 7601,
            // A fixed wire default, older than this crate's rename: nodes
            // and the scripts that rely on it must keep agreeing.
            secret: "machine-standalone".to_string(),
            shards: EntityConfig::default().shards,
            machine: None,
            fc_binary: "firecracker".to_string(),
            fc_kernel: String::new(),
            docker_cli: "docker".to_string(),
            docker_image: "harness-machine-runner:1".to_string(),
            clients: BTreeMap::new(),
            relay_base: 7651,
            egress: None,
        }
    }
}

/// How long the node waits for the cluster before serving anyway: several
/// probe intervals and elections.
const READY_TIMEOUT: Duration = Duration::from_secs(10);

/// How often the fake machine writes: enough for captures to hold something.
const FAKE_WRITE_INTERVAL: Duration = Duration::from_millis(50);

/// Join the cluster, serve the relay, and host machines until SIGTERM or
/// SIGINT; then hand off the shards this node leads and leave.
pub async fn run(opts: NodeOptions) -> Result<(), String> {
    if opts.id < 1 || opts.id > opts.nodes {
        return Err(format!(
            "--id must be in 1..={}, got {}",
            opts.nodes, opts.id
        ));
    }
    // Before any port is bound: a bad configuration is not a half-started node.
    let kind = opts.machine.ok_or(
        "--machine is required: `firecracker` (a microVM per machine; Linux with /dev/kvm), \
         `docker` (the image in a privileged container; anywhere docker runs), or `fake` (no \
         guest: durability only)",
    )?;
    let host: Option<Arc<dyn MachineHost>> = match kind {
        MachineKind::Fake => None,
        MachineKind::Firecracker if opts.fc_kernel.is_empty() => {
            return Err("--machine firecracker requires --fc-kernel \
                        (guest/machine-rootfs/build.sh builds one)"
                .to_string());
        }
        MachineKind::Firecracker => Some(hosted::microvm_host(&opts.fc_binary, &opts.fc_kernel)),
        MachineKind::Docker => Some(hosted::container_host(&opts.docker_cli, &opts.docker_image)),
    };
    let node = NodeId::new(opts.id);
    let raft_dir = opts.data.join("raft");
    let system: TcpCluster = actor_runtime::join(JoinOptions {
        node,
        voters: opts.nodes,
        peer_hosts: opts.peer_hosts.clone(),
        clients: opts.clients.clone(),
        bind_host: opts.bind_host.clone(),
        advertise_host: None,
        port_base: opts.port_base,
        secret: opts.secret.clone(),
        // Binary, not the JSON default: a workspace file moves whole in one
        // record, which JSON encodes too slowly to replicate within the quorum
        // timeout.
        codec: Codec::Postcard,
        events: Arc::new(StderrEvents { node }),
        // Plaintext, guarded by the cluster secret: for a network the operator
        // controls. Session bytes cross the relay, under the same guard.
        encryption: Encryption::PlaintextTrusted,
        membership: Box::new(move |roster| {
            let mut raft = RaftConfig::new(roster.to_vec());
            raft.storage = FileRaftWAL::factory(raft_dir);
            // An election deposes the activation that owns a machine and ends
            // its sessions, so both detectors are patient enough for three
            // debug builds sharing one laptop.
            raft.election_timeout = Duration::from_secs(2);
            raft.heartbeat_interval = Duration::from_millis(250);
            let swim = SwimConfig {
                probe_interval: Duration::from_secs(2),
                rtt: Duration::from_millis(500),
                suspect_timeout: Duration::from_secs(10),
                indirect_count: 2,
            };
            MembershipMode::Leader(LeaderMode {
                swim,
                raft,
                downing: DowningPolicy::Conservative,
            })
        }),
    })
    .await?;

    // The relay reaches a guest through the provider that boots the machines.
    let guests = host.as_ref().map(|host| {
        let (host, egress) = (Arc::clone(host), opts.egress.clone());
        Arc::new(hosted::HostedRuntimeProvider::new(
            host,
            node.to_string(),
            opts.data.join("roots"),
            egress,
        ))
    });
    let provider: Arc<dyn MachineRuntimeProvider> = match &guests {
        None => Arc::new(FakeRuntimeProvider::new(
            system.clone(),
            FAKE_WRITE_INTERVAL,
        )),
        Some(guests) => Arc::clone(guests) as Arc<dyn MachineRuntimeProvider>,
    };
    let entity_node = EntityNode::durable(system.clone(), &opts.data);
    let config = || EntityConfig {
        shards: opts.shards,
        ..EntityConfig::default()
    };
    // The machine declares the alarm facet, so the node hosts the alarm index
    // with it: the session lease holds across hibernation and failover.
    let machines: Entities<NodeMachine> = entity_node.entities_named(
        MACHINE_TYPE,
        config(),
        Arc::new(move || Machine::new(Arc::clone(&provider))),
    );

    let isolation = match &host {
        None => "no guest: durability only".to_string(),
        Some(host) => format!("{} isolation", host.isolation()),
    };
    eprintln!(
        "[{node}] joined (voter {}/{}), data {}, machine {kind:?} ({isolation})",
        opts.id,
        opts.nodes,
        opts.data.display(),
    );
    if let Some(egress) = &opts.egress {
        let unused = match &host {
            Some(host) if host.accepts_tap() => "",
            _ => ", unused: these guests take no network device",
        };
        eprintln!("[{node}] egress {egress}{unused}");
    }
    actor_runtime::wait_for_cluster(&system, READY_TIMEOUT).await;

    if let Some(addr) = &opts.admin {
        let listener = tokio::net::TcpListener::bind(addr).await;
        let listener = listener.map_err(|e| format!("bind admin {addr}: {e}"))?;
        eprintln!("[{node}] admin socket on {addr}");
        tokio::spawn(crate::admin::serve(listener, machines.clone()));
    }

    let relay_port = opts.relay_base + (opts.id - 1) as u16;
    let addr: SocketAddr = format!("{}:{relay_port}", opts.bind_host)
        .parse()
        .map_err(|e| format!("relay {}:{relay_port}: {e}", opts.bind_host))?;
    let listener = tokio::net::TcpListener::bind(addr).await;
    let listener = listener.map_err(|e| format!("bind relay {addr}: {e}"))?;
    eprintln!("[{node}] relay for front doors on {addr}");
    let agent = move |machine: EntityName| {
        let guests = guests.clone();
        async move {
            match guests {
                Some(guests) => guests.agent(&machine).await,
                None => Err(GuestError::Host(format!(
                    "{machine}: its node runs --machine fake, which has no guest to reach. Run \
                     --machine docker or --machine firecracker for a real one."
                ))),
            }
        }
    };
    tokio::spawn(relay::serve(listener, opts.secret.clone(), agent));
    if opts.clients.is_empty() {
        eprintln!(
            "[{node}] no --client given: no front door can join, so machines have no ingress"
        );
    }
    actor_runtime::shutdown_signal().await;
    // Without the handoff a restart costs one failover per shard this node
    // leads, and each failover ends a machine.
    actor_runtime::depart(&system, entity_node.hand_off_leadership()).await;
    Ok(())
}

/// The observability stream on stderr: membership and reachability
/// transitions. Dispatch-level core events are swallowed as noise.
struct StderrEvents {
    node: NodeId,
}

impl EventSink for StderrEvents {
    fn emit(&self, event: Event) {
        if event.is_membership() || std::env::var_os("MACHINE_TRACE").is_some() {
            eprintln!("[{}] {event:?}", self.node);
        }
    }
}
