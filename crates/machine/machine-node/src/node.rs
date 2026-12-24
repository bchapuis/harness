//! One node of the deployment: a cluster member that hosts machine entities
//! and runs their machines.
//!
//! A node serves no client. A gateway is a process of its own
//! (`machine-gateway`), which the node admits as a cluster client, and whose
//! channels reach this node's machines through the relay the node serves
//! (machine §3.5).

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
use actor_runtime::TcpCluster;
use entity::Entities;
use entity::EntityConfig;
use entity::EntityId;
use entity::EntityNode;
use machine::EgressConfig;
use machine::ImageConfig;
use machine::MACHINE_TYPE;
use machine::Machine;
use machine::MachineProvider;
use machine::fake::FakeProvider;
use machine::hosted;
use machine::relay;
use machine_host::HostError;
use machine_host::MachineHost;

use crate::images;

pub type NodeMachine = Machine<TcpCluster>;

/// What a node holds its machines with.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Mechanism {
    /// No machine at all: the fake provider, a task that writes the workspace,
    /// to exercise durability alone.
    Fake,
    MicroVm,
    Container,
}

/// What `node` takes from the command line.
#[derive(Clone, Debug)]
pub struct NodeConfig {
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
    /// Guards the transport and the relay. Absent on loopback only.
    pub cluster_secret: Option<String>,
    /// The same on every node: a name must hash to the same shard.
    pub shards: usize,
    /// Required: nobody gets the fake machine by not saying.
    pub mechanism: Option<Mechanism>,
    pub firecracker: String,
    pub kernel: String,
    pub container_cli: String,
    pub runner_image: String,
    /// The gateways this node admits as cluster clients, by id and host.
    pub clients: BTreeMap<NodeId, String>,
    /// Node `i`'s relay port is `relay_base + i - 1`.
    pub relay_base: u16,
    pub egress: Option<EgressConfig>,
    /// Where the machines' base images come from: every mechanism but the fake
    /// one needs it.
    pub image_store: Option<String>,
    /// What the images this node holds may take on disk.
    pub image_cache_mib: u64,
}

impl Default for NodeConfig {
    fn default() -> Self {
        NodeConfig {
            id: 0,
            nodes: 3,
            data: PathBuf::from("./machine-data"),
            bind_host: "127.0.0.1".to_string(),
            peer_hosts: BTreeMap::new(),
            admin: None,
            port_base: 7601,
            cluster_secret: None,
            shards: EntityConfig::default().shards,
            mechanism: None,
            firecracker: "firecracker".to_string(),
            kernel: String::new(),
            container_cli: "docker".to_string(),
            runner_image: "machine-runner:1".to_string(),
            clients: BTreeMap::new(),
            relay_base: 7651,
            egress: None,
            image_store: None,
            image_cache_mib: 20 * 1024,
        }
    }
}

/// How long the node waits for the cluster before serving anyway: several
/// probe intervals and elections.
const CLUSTER_READY_TIMEOUT: Duration = Duration::from_secs(15);

/// How often the fake machine writes: enough for captures to hold something.
const FAKE_WRITE_INTERVAL: Duration = Duration::from_millis(50);

/// Join the cluster, serve the relay, and host machines until SIGTERM or
/// SIGINT; then hand off the shards this node leads and leave.
pub async fn run(opts: NodeConfig) -> Result<(), String> {
    if opts.id < 1 || opts.id > opts.nodes {
        return Err(format!(
            "--id must be in 1..={}, got {}",
            opts.nodes, opts.id
        ));
    }
    // Before any port is bound: a bad configuration is not a half-started node.
    let mechanism = opts.mechanism.ok_or(
        "--mechanism is required: `microvm` (a microVM per machine; Linux with /dev/kvm), \
         `container` (the image in a privileged container; anywhere docker runs), or `fake` (no \
         machine: a task that writes the workspace, for durability only)",
    )?;
    let host: Option<Arc<dyn MachineHost>> = match mechanism {
        Mechanism::Fake => None,
        Mechanism::MicroVm if opts.kernel.is_empty() => {
            return Err("--mechanism microvm requires --kernel \
                        (guest/machine-image/build.sh builds one)"
                .to_string());
        }
        Mechanism::MicroVm => Some(hosted::microvm_host(&opts.firecracker, &opts.kernel)),
        Mechanism::Container => Some(hosted::container_host(
            &opts.container_cli,
            &opts.runner_image,
        )),
    };
    let store = match (&host, &opts.image_store) {
        (None, None) => None,
        (None, Some(_)) => {
            return Err(
                "--image-store does not apply to --mechanism fake, which boots no image"
                    .to_string(),
            );
        }
        (Some(_), None) => {
            return Err(
                "--image-store is required: the directory or the URL every node fetches \
                 the machines' base images from"
                    .to_string(),
            );
        }
        (Some(_), Some(source)) => Some(images::open(source)?),
    };
    // Bound before the node joins, and served once it has: an address in use or
    // a host that does not resolve must not take a node out of its cluster.
    let relay_port = relay_port(opts.relay_base, opts.id)?;
    let secret = opts.cluster_secret.as_deref();
    let relay_listener = actor_runtime::listen(&opts.bind_host, relay_port, secret)
        .await
        .map_err(|e| format!("relay: {e}"))?;
    let admin_listener = match &opts.admin {
        None => None,
        Some(addr) => {
            let listener = tokio::net::TcpListener::bind(addr).await;
            Some(listener.map_err(|e| format!("bind admin {addr}: {e}"))?)
        }
    };
    let node = NodeId::new(opts.id);
    // Before the node joins, hosts an entity, or serves its relay: this stops
    // the machines an earlier process of this node left running.
    let hosted_provider = match host.as_ref().zip(store) {
        None => None,
        Some((host, store)) => {
            let (host, egress) = (Arc::clone(host), opts.egress.clone());
            // By node, since nodes may share a data directory.
            let roots = opts.data.join("roots").join(node.to_string());
            let images = ImageConfig {
                store,
                dir: opts.data.join("images").join(node.to_string()),
                max_held_bytes: opts.image_cache_mib.saturating_mul(1024 * 1024),
            };
            let node = node.to_string();
            let made = hosted::HostedProvider::new(host, node, roots, images, egress).await;
            Some(Arc::new(made.map_err(|e| e.to_string())?))
        }
    };
    let raft_dir = opts.data.join("raft");
    let system: TcpCluster = actor_runtime::start(actor_runtime::NodeConfig {
        node,
        voters: opts.nodes,
        peer_hosts: opts.peer_hosts.clone(),
        clients: opts.clients.clone(),
        bind_host: opts.bind_host.clone(),
        advertise_host: None,
        port_base: opts.port_base,
        cluster_secret: opts.cluster_secret.clone(),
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
            raft.storage = FileRaftStorage::factory(raft_dir);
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

    // The relay reaches a machine through the provider that boots it.
    let provider: Arc<dyn MachineProvider> = match &hosted_provider {
        None => Arc::new(FakeProvider::new(system.clone(), FAKE_WRITE_INTERVAL)),
        Some(hosted) => Arc::clone(hosted) as Arc<dyn MachineProvider>,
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

    let grade = match &host {
        None => "no machine: durability only".to_string(),
        Some(host) => format!("{} grade", host.grade()),
    };
    eprintln!(
        "[{node}] joined (voter {}/{}), data {}, mechanism {mechanism:?} ({grade})",
        opts.id,
        opts.nodes,
        opts.data.display(),
    );
    if let Some(egress) = &opts.egress {
        let unused = unused_egress(host.as_deref());
        eprintln!("[{node}] egress {egress}{unused}");
    }
    actor_runtime::wait_for_cluster(&system, CLUSTER_READY_TIMEOUT).await;

    if let Some(listener) = admin_listener {
        let addr = listener.local_addr().map_err(|e| e.to_string())?;
        eprintln!("[{node}] admin socket on {addr}");
        if !addr.ip().is_loopback() {
            eprintln!(
                "[{node}] WARNING: the admin socket asks for no credentials, and {addr} is not \
                 loopback: whoever reaches it commands every machine"
            );
        }
        tokio::spawn(crate::admin::serve(listener, machines.clone()));
    }

    let addr = relay_listener.local_addr().map_err(|e| e.to_string())?;
    eprintln!("[{node}] relay for gateways on {addr}");
    let connect_guest = move |machine: EntityId| {
        let hosted_provider = hosted_provider.clone();
        async move {
            match hosted_provider {
                Some(hosted) => hosted.connect_guest(&machine).await,
                None => Err(HostError::Mechanism(format!(
                    "{machine}: its node runs --mechanism fake, which has no machine to reach. Run \
                     --mechanism container or --mechanism microvm for a real one."
                ))),
            }
        }
    };
    tokio::spawn(relay::serve(
        relay_listener,
        // The relay reads no secret as an empty one (machine §3.5).
        opts.cluster_secret.clone().unwrap_or_default(),
        connect_guest,
    ));
    if opts.clients.is_empty() {
        eprintln!("[{node}] no --client given: no gateway can join, so machines have no ingress");
    }
    actor_runtime::stop_signal().await;
    // Without the handoff a restart costs one failover per shard this node
    // leads, and each failover ends a machine.
    actor_runtime::stop(&system, entity_node.transfer_all_leadership()).await;
    Ok(())
}

/// Node `id`'s relay port. Both come from an operator's flags, so one with no
/// port is an error.
fn relay_port(relay_base: u16, id: u64) -> Result<u16, String> {
    let port = u64::from(relay_base).checked_add(id - 1);
    port.and_then(|port| u16::try_from(port).ok())
        .ok_or_else(|| format!("--id {id} has no relay port above --relay-base {relay_base}"))
}

/// What the node's egress line says when `host` gives its machines no network.
fn unused_egress(host: Option<&dyn MachineHost>) -> &'static str {
    match host {
        Some(host) if host.supports_network() => "",
        _ => ", unused: these machines take no network device",
    }
}

/// The observability stream on stderr: membership and reachability
/// transitions. Dispatch-level actor events are swallowed as noise.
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_relay_port_follows_the_node_id() {
        assert_eq!(relay_port(7651, 3), Ok(7653));
        assert!(relay_port(u16::MAX, 2).is_err());
        assert!(relay_port(7651, u64::MAX).is_err());
    }

    #[test]
    fn an_operator_is_told_of_egress_its_mechanism_cannot_use() {
        let microvm = hosted::microvm_host("firecracker", "vmlinux");
        let container = hosted::container_host("docker", "runner:1");
        let unused = ", unused: these machines take no network device";
        assert_eq!(unused_egress(Some(&*microvm)), "");
        assert_eq!(unused_egress(Some(&*container)), unused);
        assert_eq!(unused_egress(None), unused);
    }

    /// A node that boots images says where from, before anything has started.
    #[tokio::test]
    async fn a_node_without_an_image_store_is_refused_unless_it_boots_no_image() {
        let data = tempfile::tempdir().expect("tempdir");
        for (mechanism, image_store, why) in [
            (Mechanism::Container, None, "is required"),
            (Mechanism::Fake, Some("images"), "does not apply"),
            (Mechanism::Container, Some("s3://images"), "unsupported"),
        ] {
            let opts = NodeConfig {
                id: 1,
                data: data.path().join("node"),
                mechanism: Some(mechanism),
                image_store: image_store.map(str::to_string),
                ..NodeConfig::default()
            };
            let failed = run(opts).await.expect_err("refused");
            assert!(failed.contains("--image-store"), "{failed}");
            assert!(failed.contains(why), "{failed}");
        }
        assert!(!data.path().join("node").exists(), "nothing was started");
    }

    /// Nothing else has started when it fails, so the error comes at once.
    #[tokio::test]
    async fn a_relay_port_in_use_fails_the_node_before_it_joins() {
        let data = tempfile::tempdir().expect("tempdir");
        let taken = tokio::net::TcpListener::bind("127.0.0.1:0").await;
        let taken = taken.expect("bind");
        let opts = NodeConfig {
            id: 1,
            data: data.path().join("node"),
            mechanism: Some(Mechanism::Fake),
            relay_base: taken.local_addr().expect("address").port(),
            ..NodeConfig::default()
        };
        let failed = run(opts).await.expect_err("the port is taken");
        assert!(failed.contains("relay: bind"), "{failed}");
        assert!(!data.path().join("node").exists(), "nothing was started");
    }

    /// The relay reaches into guests, and it is bound before the runtime
    /// starts.
    #[tokio::test]
    async fn no_secret_off_loopback_fails_the_node_and_leaves_no_relay() {
        let data = tempfile::tempdir().expect("tempdir");
        let free = tokio::net::TcpListener::bind("127.0.0.1:0").await;
        let relay = free.expect("bind").local_addr().expect("address");
        let opts = NodeConfig {
            id: 1,
            data: data.path().join("node"),
            mechanism: Some(Mechanism::Fake),
            bind_host: "0.0.0.0".to_string(),
            relay_base: relay.port(),
            ..NodeConfig::default()
        };
        let failed = run(opts).await.expect_err("no secret");
        assert!(failed.contains("not loopback"), "{failed}");
        assert!(tokio::net::TcpStream::connect(relay).await.is_err());
        assert!(!data.path().join("node").exists(), "nothing was started");
    }
}
