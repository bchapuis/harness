//! The gateway's attachments against a real node on loopback: one voter that
//! hosts machines, and the gateway as its client. The machines are the fake
//! provider's, whose boot a test can hold.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::AtomicU16;
use std::sync::atomic::Ordering;
use std::time::Duration;

use actor::Codec;
use actor::NodeId;
use actor_cluster::DowningPolicy;
use actor_cluster::LeaderMode;
use actor_cluster::MembershipMode;
use actor_cluster::RaftConfig;
use actor_cluster::SwimConfig;
use actor_runtime::Encryption;
use actor_runtime::FileRaftStorage;
use entity::EntityConfig;
use entity::EntityExt;
use entity::EntityNode;
use machine::BootSpec;
use machine::ImageId;
use machine::ImageStatus;
use machine::MACHINE_TYPE;
use machine::MachineProvider;
use machine::ProviderError;
use machine::Provision;
use machine::ReadStatus;
use machine::RunningMachine;
use machine::fake::FakeProvider;
use tokio::sync::Semaphore;

use super::*;

/// Boots a fake machine, and pulls its workspace, once the test lets it. The
/// machine answers no command while it waits for either. Its image is being
/// fetched for as long as the test says so.
struct HeldProvider {
    fake: FakeProvider<TcpCluster>,
    boots: Arc<Semaphore>,
    pulls: Arc<Semaphore>,
    fetching: Arc<AtomicBool>,
}

struct HeldMachine {
    fake: Arc<dyn RunningMachine>,
    pulls: Arc<Semaphore>,
}

impl RunningMachine for HeldMachine {
    fn alive(&self) -> actor::BoxFuture<'_, bool> {
        self.fake.alive()
    }

    fn stop(&self) -> actor::BoxFuture<'_, ()> {
        self.fake.stop()
    }

    fn pull_workspace(&self) -> actor::BoxFuture<'_, Result<(), ProviderError>> {
        Box::pin(async {
            let _pull = self.pulls.acquire().await.expect("never closed");
            self.fake.pull_workspace().await
        })
    }
}

impl MachineProvider for HeldProvider {
    fn prepare_image(
        &self,
        _image: &ImageId,
    ) -> actor::BoxFuture<'static, Result<ImageStatus, ProviderError>> {
        let status = match self.fetching.load(Ordering::Relaxed) {
            true => ImageStatus::Fetching,
            false => ImageStatus::Held,
        };
        Box::pin(async move { Ok(status) })
    }

    fn start(
        &self,
        spec: BootSpec,
    ) -> actor::BoxFuture<'static, Result<Arc<dyn RunningMachine>, ProviderError>> {
        let boot = self.fake.start(spec);
        let (boots, pulls) = (Arc::clone(&self.boots), Arc::clone(&self.pulls));
        Box::pin(async move {
            boots.acquire().await.expect("never closed").forget();
            let fake = boot.await?;
            Ok(Arc::new(HeldMachine { fake, pulls }) as Arc<dyn RunningMachine>)
        })
    }
}

async fn system(port_base: u16, id: u64, membership: Membership) -> TcpCluster {
    let config = actor_runtime::NodeConfig {
        node: NodeId::new(id),
        voters: 1,
        peer_hosts: BTreeMap::new(),
        clients: match id {
            1 => [(NodeId::new(2), "127.0.0.1".to_string())].into(),
            _ => BTreeMap::new(),
        },
        bind_host: "127.0.0.1".to_string(),
        advertise_host: None,
        port_base,
        cluster_secret: Some("test".to_string()),
        codec: Codec::Postcard,
        events: Arc::new(()),
        encryption: Encryption::PlaintextTrusted,
        membership,
    };
    actor_runtime::start(config).await.expect("start")
}

type Membership = Box<dyn FnOnce(&[NodeId]) -> MembershipMode>;

struct Rig {
    /// Holds the node's journal for the rig's life.
    _data: tempfile::TempDir,
    boots: Arc<Semaphore>,
    pulls: Arc<Semaphore>,
    fetching: Arc<AtomicBool>,
    machines: Entities<GatewayMachine>,
    gateway: Arc<ClusterGateway>,
}

/// Node 1, over what `data` holds.
async fn node(
    data: &std::path::Path,
    port_base: u16,
    boots: &Arc<Semaphore>,
    pulls: &Arc<Semaphore>,
    fetching: &Arc<AtomicBool>,
) -> Entities<GatewayMachine> {
    let raft_dir = data.join("raft");
    let membership: Membership = Box::new(move |roster| {
        let mut raft = RaftConfig::new(roster.to_vec());
        raft.storage = FileRaftStorage::factory(raft_dir);
        MembershipMode::Leader(LeaderMode {
            swim: SwimConfig {
                probe_interval: Duration::from_secs(2),
                rtt: Duration::from_millis(500),
                suspect_timeout: Duration::from_secs(10),
                indirect_count: 2,
            },
            raft,
            downing: DowningPolicy::Conservative,
        })
    });
    let system = system(port_base, 1, membership).await;
    let provider: Arc<dyn MachineProvider> = Arc::new(HeldProvider {
        fake: FakeProvider::new(system.clone(), Duration::from_millis(50)),
        boots: Arc::clone(boots),
        pulls: Arc::clone(pulls),
        fetching: Arc::clone(fetching),
    });
    let config = EntityConfig {
        shards: 1,
        ..EntityConfig::default()
    };
    let machines = EntityNode::durable(system.clone(), data).entities_named(
        MACHINE_TYPE,
        config,
        Arc::new(move || Machine::new(Arc::clone(&provider))),
    );
    actor_runtime::wait_for_cluster(&system, Duration::from_secs(10)).await;
    machines
}

async fn provision(machines: &Entities<GatewayMachine>, name: &str) {
    let provision = Provision {
        owner: "alice".into(),
        base_image: ImageId::default(),
        vcpus: 1,
        memory_mib: 128,
        checkpoint: Duration::from_millis(200),
        lease: Duration::from_millis(200),
        authorized_keys: BTreeMap::new(),
    };
    let provisioned = machines.entity(name).ask(provision).await;
    provisioned.expect("ask").expect("provision");
}

impl Rig {
    /// A provisioned `dev-box`, whose first `boots` boots are not held, and a
    /// gateway that waits `attach_timeout` for an attach.
    async fn new(boots: usize, attach_timeout: Duration) -> Rig {
        let data = tempfile::tempdir().expect("tempdir");
        let port_base = two_ports();
        let boots = Arc::new(Semaphore::new(boots));
        let pulls = Arc::new(Semaphore::new(1));
        let fetching = Arc::new(AtomicBool::new(false));
        let machines = node(data.path(), port_base, &boots, &pulls, &fetching).await;
        provision(&machines, "dev-box").await;

        let observes = Box::new(|_: &[NodeId]| MembershipMode::Static { detector: None });
        let client = system(port_base, 2, observes).await;
        let seen = eventually("the machine type", async || {
            client.entities_client::<GatewayMachine>(MACHINE_TYPE)
        })
        .await;
        let relays = Relays::new(vec![], "test");
        let timeout = Duration::from_secs(1);
        let gateway = ClusterGateway::with_timeouts(client, seen, relays, timeout, attach_timeout);
        Rig {
            _data: data,
            boots,
            pulls,
            fetching,
            machines,
            gateway: Arc::new(gateway),
        }
    }

    /// How many attachments `machine` holds, and how many it ever journaled.
    async fn attachments(&self, machine: &str) -> (usize, u64) {
        let status = self.machines.entity(machine).ask(ReadStatus).await;
        let status = status.expect("status");
        (status.attachments.len(), status.attached)
    }

    /// Wait until the machine has journaled its first attachment and holds
    /// none.
    async fn emptied(&self) {
        eventually("the attachment's end", async || {
            (self.attachments("dev-box").await == (0, 1)).then_some(())
        })
        .await;
    }
}

fn dev_box() -> EntityId {
    EntityId::new(MACHINE_TYPE, "dev-box")
}

/// Two ports in a row, for a node and its client, that no other test of this
/// process was given, nor one of a process beside it. Below the range the
/// system gives out on its own.
fn two_ports() -> u16 {
    static NEXT: AtomicU16 = AtomicU16::new(0);
    let free = |port| std::net::TcpListener::bind(("127.0.0.1", port)).is_ok();
    let base = 20_000 + (std::process::id() % 400) as u16 * 64;
    loop {
        let port = base + NEXT.fetch_add(2, Ordering::Relaxed);
        if free(port) && free(port + 1) {
            return port;
        }
    }
}

/// Poll `ready`, for at most half a minute.
async fn eventually<T>(what: &str, ready: impl AsyncFn() -> Option<T>) -> T {
    for _ in 0..300 {
        if let Some(value) = ready().await {
            return value;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    panic!("{what} never happened");
}

const LONG: Duration = Duration::from_secs(30);

#[tokio::test(flavor = "multi_thread")]
async fn an_attach_that_times_out_leaves_no_attachment() {
    let rig = Rig::new(0, Duration::from_millis(500)).await;
    let attached = rig.gateway.attach(&dev_box(), "alice").await;
    attached.expect_err("the boot outlasts the attach");
    // The machine boots all the same, and journals the attachment.
    rig.boots.add_permits(2);
    rig.emptied().await;
}

/// The member's end cannot tell the machine here: its stop is held back, as
/// when the gateway's process has ended.
#[tokio::test(flavor = "multi_thread")]
async fn an_attach_given_up_is_ended_by_its_id() {
    let rig = Rig::new(0, Duration::from_millis(500)).await;
    // Another holder of the member, for as long as the test runs.
    let gateway = Arc::clone(&rig.gateway);
    let attach = tokio::spawn(async move { gateway.attach(&dev_box(), "alice").await });
    let member = eventually("the attach", async || {
        let mut held = rig.gateway.ledger.held();
        let held = held.values_mut().next()?;
        let idle = Member(rig.gateway.system.spawn(GatewayMember));
        Some(std::mem::replace(&mut held.member, idle))
    });
    let _member = member.await;
    attach.await.expect("no panic").expect_err("timed out");
    rig.boots.add_permits(2);
    rig.emptied().await;
    eventually("the confirmation", async || {
        rig.gateway.ledger.held().is_empty().then_some(())
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn an_attach_its_caller_drops_leaves_no_attachment() {
    let rig = Rig::new(0, LONG).await;
    let machine = dev_box();
    let attach = rig.gateway.attach(&machine, "alice");
    let dropped = tokio::time::timeout(Duration::from_millis(500), attach).await;
    dropped.expect_err("the boot outlasts the caller");
    rig.boots.add_permits(2);
    rig.emptied().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_detach_is_asked_again_until_the_machine_confirms_it() {
    let rig = Rig::new(1, LONG).await;
    let id = rig.gateway.attach(&dev_box(), "alice").await;
    let id = id.expect("attach");
    // The next capture, due every 200 ms, waits and holds the machine.
    let held = rig.pulls.acquire().await.expect("never closed");
    tokio::time::sleep(Duration::from_secs(1)).await;
    let gateway = Arc::clone(&rig.gateway);
    let detach = tokio::spawn(async move { gateway.detach(&dev_box(), id).await });
    // Past the gateway's one-second limit on a command.
    tokio::time::sleep(Duration::from_secs(3)).await;
    assert!(!detach.is_finished(), "the machine has confirmed nothing");
    assert_eq!(rig.gateway.ledger.held().len(), 1);

    drop(held);
    rig.emptied().await;
    let confirmed = tokio::time::timeout(LONG, detach).await;
    confirmed.expect("the detach ends").expect("no panic");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_gateway_that_stops_ends_every_attachment_the_one_in_flight_too() {
    let rig = Rig::new(1, LONG).await;
    // One that is live, and one whose machine still boots.
    let live = rig.gateway.attach(&dev_box(), "alice").await;
    live.expect("attach");
    let other = EntityId::new(MACHINE_TYPE, "other-box");
    provision(&rig.machines, "other-box").await;
    let (gateway, booting) = (Arc::clone(&rig.gateway), other.clone());
    let attach = tokio::spawn(async move { gateway.attach(&booting, "bob").await });
    tokio::time::sleep(Duration::from_millis(500)).await;

    // The attach is given up at once, though the machine still boots.
    let gateway = Arc::clone(&rig.gateway);
    let stop = tokio::spawn(async move { gateway.stop().await });
    let given_up = tokio::time::timeout(Duration::from_secs(5), attach).await;
    let given_up = given_up.expect("in time").expect("no panic");
    assert!(given_up.expect_err("stopping").0.contains("stopping"));
    rig.boots.add_permits(1);
    assert_eq!(stop.await.expect("no panic"), 0);
    assert_eq!(rig.attachments("other-box").await, (0, 1));
    assert_eq!(rig.attachments("dev-box").await, (0, 1));
    let refused = rig.gateway.attach(&dev_box(), "alice").await;
    assert!(refused.expect_err("stopping").0.contains("stopping"));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_gateway_gone_before_the_boot_ends_leaves_no_attachment() {
    let mut rig = Rig::new(0, LONG).await;
    Arc::get_mut(&mut rig.gateway).expect("one").stop_timeout = Duration::from_millis(500);
    let gateway = Arc::clone(&rig.gateway);
    let attach = tokio::spawn(async move { gateway.attach(&dev_box(), "alice").await });
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert_eq!(rig.gateway.stop().await, 1, "the machine still boots");
    attach.await.expect("no panic").expect_err("given up");
    // The last the process does: nothing is asked again.
    rig.gateway.system.stop();
    rig.boots.add_permits(2);
    rig.emptied().await;
}

/// Machine-gateway §3.1: a client waits out a fetch, and hears of one that
/// takes too long.
#[tokio::test(flavor = "multi_thread")]
async fn an_attach_waits_for_the_image_and_says_when_it_gave_up() {
    let rig = Rig::new(2, Duration::from_secs(4)).await;
    rig.fetching.store(true, Ordering::Relaxed);
    let refused = rig.gateway.attach(&dev_box(), "alice").await;
    let refused = refused.expect_err("the fetch outlasts the attach").0;
    assert!(refused.contains("still being fetched"), "{refused}");
    assert_eq!(rig.attachments("dev-box").await, (0, 0));
    assert!(rig.gateway.ledger.held().is_empty(), "nothing to end");

    let gateway = Arc::clone(&rig.gateway);
    let attach = tokio::spawn(async move { gateway.attach(&dev_box(), "alice").await });
    tokio::time::sleep(Duration::from_millis(1500)).await;
    assert!(!attach.is_finished(), "the client waits");
    rig.fetching.store(false, Ordering::Relaxed);
    attach.await.expect("no panic").expect("attached");
    assert_eq!(rig.attachments("dev-box").await, (1, 1));
}
