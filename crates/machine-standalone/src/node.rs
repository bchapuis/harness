//! One node of the deployment: a cluster member that hosts machine entities
//! and runs their SSH front doors in process.
//!
//! The door is in process because a bridged channel ends at a guest on the
//! same node: each node's door serves the machines that node leads, and a
//! client reconnects when leadership moves.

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
use actor_core::ActorSystem;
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
use entity::cluster::AlarmIndex;
use entity::cluster::EntityNode;
use machine_entity::EgressConfig;
use machine_entity::MACHINE_TYPE;
use machine_entity::Machine;
use machine_entity::MachineRuntimeProvider;
use machine_entity::fake::FakeRuntimeProvider;
use machine_entity::hosted;
use machine_frontdoor::serve_connection;
use machine_host::MachineHost;

use crate::door::Door;
use crate::door::FrontDoorMember;
use crate::door::NodeMachine;

/// What a node holds its guests with.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum MachineKind {
    /// No guest at all: a task that writes the disk, for durability alone.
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
    pub peer_hosts: BTreeMap<u64, String>,
    /// Where the admin socket listens, if it does.
    pub admin: Option<String>,
    /// Node `i`'s transport port is `port_base + i - 1`.
    pub port_base: u16,
    pub secret: String,
    /// The same on every node: a name must hash to the same shard.
    pub shards: usize,
    /// Required: nobody gets the fake guest by not saying.
    pub machine: Option<MachineKind>,
    pub fc_binary: String,
    pub fc_kernel: String,
    pub docker_cli: String,
    pub docker_image: String,
    /// The machine each SSH port serves. One per port, because SSH presents
    /// the host key before any user name could pick a machine.
    pub doors: BTreeMap<u16, String>,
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
            secret: "machine-standalone".to_string(),
            shards: EntityConfig::default().shards,
            machine: None,
            fc_binary: "firecracker".to_string(),
            fc_kernel: String::new(),
            docker_cli: "docker".to_string(),
            docker_image: "harness-machine-runner:1".to_string(),
            doors: BTreeMap::new(),
            egress: None,
        }
    }
}

/// How long the node waits for the cluster before serving anyway: several
/// probe intervals and elections.
const READY_TIMEOUT: Duration = Duration::from_secs(10);

/// How often the fake guest writes: enough for captures to hold something.
const FAKE_WRITE_INTERVAL: Duration = Duration::from_millis(50);

/// Join the cluster, open the doors, and host machines until SIGTERM or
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
        node: opts.id,
        voters: opts.nodes,
        peer_hosts: opts.peer_hosts.clone(),
        clients: BTreeMap::new(),
        bind_host: opts.bind_host.clone(),
        advertise_host: None,
        port_base: opts.port_base,
        secret: opts.secret.clone(),
        // Binary, not the JSON default: a disk moves as 1 MiB blocks, which
        // JSON encodes too slowly to replicate within the quorum timeout.
        codec: Codec::Postcard,
        events: Arc::new(StderrEvents { node }),
        // Plaintext, guarded by the cluster secret: for a network the operator
        // controls. No session bytes cross this transport.
        encryption: Encryption::PlaintextTrusted,
        membership: Box::new(move |roster| {
            let mut raft = RaftConfig::new(roster.to_vec());
            raft.storage = FileRaftWAL::factory(raft_dir);
            // An election deposes the activation that owns a guest and ends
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

    let provider: Arc<dyn MachineRuntimeProvider> = match &host {
        None => Arc::new(FakeRuntimeProvider::new(
            system.clone(),
            FAKE_WRITE_INTERVAL,
        )),
        Some(host) => {
            let (host, egress) = (Arc::clone(host), opts.egress.clone());
            Arc::new(hosted::HostedRuntimeProvider::new(
                host,
                node.to_string(),
                egress,
            ))
        }
    };
    let (entity_node, entity_store) = EntityNode::durable(system.clone(), &opts.data);
    let config = |data_dir| EntityConfig {
        shards: opts.shards,
        entity_store: Some(entity_store.clone()),
        data_dir,
        ..EntityConfig::default()
    };
    // The alarm index wakes a machine whose alarm is due, so the session
    // lease holds across hibernation and failover.
    let alarms: Entities<AlarmIndex<TcpCluster>> = entity_node.entities(config(None));
    let entity_node = entity_node.alarm_index(alarms);
    let machines: Entities<NodeMachine> = entity_node.entities_named(
        MACHINE_TYPE,
        config(Some(opts.data.join("facets"))),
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
        eprintln!(
            "[{node}] egress out {} for up to {} machines from {}{unused}",
            egress.uplink, egress.guest_pool_slots, egress.guest_pool_base
        );
    }
    actor_runtime::wait_for_cluster(&system, opts.nodes as usize, READY_TIMEOUT).await;

    if let Some(addr) = &opts.admin {
        let listener = tokio::net::TcpListener::bind(addr).await;
        let listener = listener.map_err(|e| format!("bind admin {addr}: {e}"))?;
        eprintln!("[{node}] admin socket on {addr}");
        tokio::spawn(crate::admin::serve(listener, machines.clone()));
    }

    let door = Arc::new(Door {
        machines,
        member: system.spawn(FrontDoorMember).id().clone(),
        node,
        host,
    });
    for (port, name) in &opts.doors {
        let addr: SocketAddr = format!("{}:{port}", opts.bind_host)
            .parse()
            .map_err(|e| format!("door {port}={name}: {e}"))?;
        let listener = tokio::net::TcpListener::bind(addr).await;
        let listener = listener.map_err(|e| format!("bind door {addr}: {e}"))?;
        let machine = EntityName::new(MACHINE_TYPE, name.clone());
        eprintln!("[{node}] ssh front door for {machine} on {addr}");
        tokio::spawn(serve_door(listener, machine, Arc::clone(&door)));
    }
    if opts.doors.is_empty() {
        eprintln!("[{node}] no --door given: hosting machines with no ingress");
    }
    actor_runtime::shutdown_signal().await;
    // Without the handoff a restart costs one failover per shard this node
    // leads, and each failover ends a guest.
    actor_runtime::depart(&system, entity_node.hand_off_leadership()).await;
    Ok(())
}

/// Serve SSH connections to `machine` until the process ends.
async fn serve_door(listener: tokio::net::TcpListener, machine: EntityName, door: Arc<Door>) {
    let node = door.node;
    loop {
        let (stream, peer) = match listener.accept().await {
            Ok(accepted) => accepted,
            Err(e) => {
                eprintln!("[{node}] door {machine}: accept: {e}");
                continue;
            }
        };
        let (machine, door) = (machine.clone(), Arc::clone(&door));
        tokio::spawn(async move {
            let served = serve_connection(stream, machine.clone(), Arc::clone(&door), door).await;
            if let Err(e) = served {
                eprintln!("[{node}] door {machine} from {peer}: {e}");
            }
        });
    }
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
