//! The production provider (machine-host §3.1): a machine held through a
//! [`MachineHost`], over the workspace facet's directory as its mount
//! (machine-host §3.3).
//!
//! The guest's drive is a copy of its base image, made at boot and removed
//! with the running machine, so a root never outlives its machine. A node
//! killed outright leaves both, and the roots it left name the machines its
//! next process stops, and whose egress it removes, before anything else. Where the mechanism copies
//! the workspace, the copy moves through the guest.
//! `machine-guest` ships in the user's own image, so every exchange with it is
//! bounded in size and in time: a guest that stops answering costs a capture
//! its workspace delta, never the alarm that is the session lease.

use std::collections::BTreeMap;
use std::io;
use std::path::Path;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::Mutex;
use std::time::Duration;

use actor::BoxFuture;
use entity::EntityId;
use entity::facet::BlobId;
use machine_host::Duplex;
use machine_host::GUEST_TIMEOUT;
use machine_host::HostError;
use machine_host::LiveMachine;
use machine_host::MachineHost;
use machine_host::MachineName;
use machine_host::MachineSpec;
use machine_host::Network;
use machine_host::container::ContainerHost;
use machine_host::microvm::MicroVmHost;
use machine_host::mount;
use machine_proto::ChannelRequest;
use machine_proto::GUEST_PORT;
use machine_proto::aio;

use super::BootSpec;
use super::ImageConfig;
use super::ImageStatus;
use super::MachineProvider;
use super::ProviderError;
use super::RunningMachine;
use super::images::NodeImages;
use crate::ImageId;
use crate::egress;
use crate::egress::Egress;
use crate::egress::EgressConfig;
use crate::egress::Wired;

/// Names the machines of persistent machines apart from any other on the host.
const NAME_PREFIX: &str = "machine";

/// The bound on asking the mechanism whether a machine still runs.
const ALIVE_TIMEOUT: Duration = Duration::from_secs(5);

/// Firecracker microVMs, from the VMM binary and a guest kernel.
pub fn microvm_host(
    binary: impl Into<PathBuf>,
    kernel: impl Into<PathBuf>,
) -> Arc<dyn MachineHost> {
    Arc::new(MicroVmHost::new(binary, kernel, NAME_PREFIX))
}

/// Containers of `runner_image`, which mounts a machine's root and runs its
/// guest (`guest/machine-runner`).
pub fn container_host(
    cli: impl Into<String>,
    runner_image: impl Into<String>,
) -> Arc<dyn MachineHost> {
    Arc::new(ContainerHost::new(cli, NAME_PREFIX).runner_image(runner_image))
}

/// Boots a node's machines on its [`MachineHost`], and reaches their guests.
/// One value does both because both must give a machine the same name.
pub struct HostedProvider {
    host: Arc<dyn MachineHost>,
    node: String,
    roots: PathBuf,
    images: Arc<NodeImages>,
    egress: Option<Arc<Egress>>,
    serving: Serving,
}

/// The machines this process started and has not stopped, by entity. Only
/// these are reached: a name alone could also find a machine an earlier
/// process left.
type Serving = Arc<Mutex<BTreeMap<EntityId, Arc<dyn LiveMachine>>>>;

/// One machine's place among those being served, given up when dropped.
struct Served {
    serving: Serving,
    machine: EntityId,
    live: Arc<dyn LiveMachine>,
}

impl Served {
    fn new(serving: Serving, machine: EntityId, live: Arc<dyn LiveMachine>) -> Served {
        let mut machines = serving.lock().expect("serving");
        machines.insert(machine.clone(), Arc::clone(&live));
        drop(machines);
        Served {
            serving,
            machine,
            live,
        }
    }
}

impl Drop for Served {
    fn drop(&mut self) {
        let mut machines = self.serving.lock().expect("serving");
        // A later machine of the same entity keeps its place.
        let found = machines.get(&self.machine);
        if found.is_some_and(|live| Arc::ptr_eq(live, &self.live)) {
            machines.remove(&self.machine);
        }
    }
}

/// A machine's root: a copy of its base image, removed when dropped.
struct Root(PathBuf);

impl Drop for Root {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.0);
    }
}

impl HostedProvider {
    /// `node` scopes the machines' names, and `roots` is the directory, this
    /// node's own, that holds each running machine's root, copied from the
    /// images of `images`. A machine gets a network
    /// only with an `egress` configuration and a host that supports it.
    ///
    /// The machines an earlier process of this node left running are stopped
    /// first and their egress removed. One that might still run fails the
    /// call: it could write the directory its successor is started over.
    pub async fn new(
        host: Arc<dyn MachineHost>,
        node: impl Into<String>,
        roots: impl Into<PathBuf>,
        images: ImageConfig,
        egress: Option<EgressConfig>,
    ) -> Result<HostedProvider, ProviderError> {
        HostedProvider::with_runner(host, node, roots, images, egress, Arc::new(egress::run)).await
    }

    /// [`new`](HostedProvider::new), with `run` in place of the host's
    /// programs.
    async fn with_runner(
        host: Arc<dyn MachineHost>,
        node: impl Into<String>,
        roots: impl Into<PathBuf>,
        images: ImageConfig,
        egress: Option<EgressConfig>,
        run: egress::Run,
    ) -> Result<HostedProvider, ProviderError> {
        let egress = egress.filter(|_| host.supports_network());
        let egress = egress.map(|config| Egress::new(config, Arc::clone(&run)));
        let (node, roots) = (node.into(), roots.into());
        let failed = |e| ProviderError(format!("roots {}: {e}", roots.display()));
        std::fs::create_dir_all(&roots).map_err(failed)?;
        // One spelling, since the machines' names are taken from it.
        let roots = roots.canonicalize().map_err(failed)?;
        let provider = HostedProvider {
            host,
            node,
            roots,
            images: NodeImages::new(images)?,
            egress,
            serving: Serving::default(),
        };
        provider.stop_leftovers(&run).await?;
        Ok(provider)
    }

    /// Stop every machine whose root an earlier process of this node left, and
    /// remove its egress and the root. A root goes only once its machine is
    /// known to be gone, so a failure leaves it for the next attempt. The
    /// egress goes even if this process gives its machines none.
    async fn stop_leftovers(&self, run: &egress::Run) -> Result<(), ProviderError> {
        let failed = |e| ProviderError(format!("roots {}: {e}", self.roots.display()));
        for entry in std::fs::read_dir(&self.roots).map_err(failed)? {
            let root = entry.map_err(failed)?.path();
            if let Some(id) = root.file_stem().and_then(|stem| stem.to_str()) {
                let name = MachineName::on_node(&self.node, id);
                let stopped = machine_host::stop_leftover(&*self.host, &name).await;
                stopped.map_err(|e| {
                    let name = name.as_str();
                    ProviderError(format!("{name}, left by an earlier process: {e}"))
                })?;
                if self.host.supports_network()
                    && let Err(e) = egress::remove(run, id)
                {
                    eprintln!("machine egress: {id}, left by an earlier process: {e}");
                }
            }
            std::fs::remove_file(&root).map_err(failed)?;
        }
        Ok(())
    }

    /// What the machine's name on this node and its root file use: a digest,
    /// since an entity's id may hold characters a path or a container name
    /// cannot. It covers the roots' path, so two clusters on one host can
    /// number their nodes alike and not stop each other's machines.
    fn local_id(&self, machine: &EntityId) -> String {
        let scoped = format!("{}\n{machine}", self.roots.display());
        BlobId::of(scoped.as_bytes()).to_string()
    }

    /// A stream to `machine`'s guest, on which the caller opens a channel.
    /// [`HostError::Gone`] unless this process started the machine and it
    /// still runs. The caller bounds the call in time.
    pub async fn connect_guest(&self, machine: &EntityId) -> Result<Box<dyn Duplex>, HostError> {
        let live = self.serving.lock().expect("serving").get(machine).cloned();
        let live = live.ok_or_else(|| HostError::Gone(format!("{machine}: not run here")))?;
        match live.connect(GUEST_PORT).await {
            // A guest that cannot be reached is not a machine that is gone.
            Err(HostError::Gone(e)) if live.alive().await => Err(HostError::Mechanism(e)),
            connected => connected,
        }
    }

    /// Open a channel of `kind` to `machine`'s guest.
    pub async fn open_channel(
        &self,
        machine: &EntityId,
        kind: &ChannelRequest,
    ) -> Result<Box<dyn Duplex>, HostError> {
        let mut channel = self.connect_guest(machine).await?;
        let opened = aio::open(&mut channel, kind).await;
        opened.map_err(|e| HostError::Mechanism(format!("{machine}: channel header: {e}")))?;
        Ok(channel)
    }
}

/// Copy `base_image` to `root`, off the async threads: an image is large.
async fn fresh_root(base_image: PathBuf, root: PathBuf) -> io::Result<Root> {
    let copy = move || {
        std::fs::create_dir_all(root.parent().expect("a root has a directory"))?;
        let root = Root(root);
        std::fs::copy(&base_image, &root.0)?;
        Ok(root)
    };
    tokio::task::spawn_blocking(copy).await?
}

impl MachineProvider for HostedProvider {
    fn prepare_image(
        &self,
        image: &ImageId,
    ) -> BoxFuture<'static, Result<ImageStatus, ProviderError>> {
        Box::pin(Arc::clone(&self.images).prepare(*image))
    }

    fn start(
        &self,
        spec: BootSpec,
    ) -> BoxFuture<'static, Result<Arc<dyn RunningMachine>, ProviderError>> {
        let host = Arc::clone(&self.host);
        let machine = spec.machine;
        let id = self.local_id(&machine);
        let root = self.roots.join(format!("{id}.img"));
        let base_image = self.images.path(&spec.base_image);
        let serving = Arc::clone(&self.serving);
        let mut egress = self.egress.clone();
        let mut machine_spec = MachineSpec {
            name: MachineName::on_node(&self.node, &id),
            image: root.clone(),
            workspace: spec.workspace.clone(),
            vcpus: spec.vcpus,
            memory_mib: spec.memory_mib,
            network: None,
        };
        Box::pin(async move {
            let (root, wired, live) = loop {
                let copied = fresh_root(base_image.clone(), root.clone()).await;
                let root = copied.map_err(|e| {
                    ProviderError(format!(
                        "{machine}: root from base image {}: {e}",
                        spec.base_image
                    ))
                })?;
                // After the root, which names the egress: a node killed in
                // between leaves nothing its next process cannot find. A boot
                // that fails drops both. Egress never fails a boot, so a
                // machine whose egress cannot be installed has no network
                // device.
                let wired = egress.as_ref().and_then(|egress| {
                    let wired = egress.wire(&id, &machine, &spec.egress);
                    wired
                        .inspect(|w| {
                            eprintln!("machine egress: {machine} is {} on {}", w.guest, w.tap())
                        })
                        .inspect_err(|e| {
                            eprintln!("machine egress: {machine} boots without a NIC: {e}")
                        })
                        .ok()
                });
                machine_spec.network = wired.as_ref().map(|wired| Network {
                    host_device: wired.tap().to_owned(),
                    guest_mac: wired.guest_mac.clone(),
                    guest: wired.guest,
                    gateway: wired.gateway,
                    prefix: egress::SUBNET_PREFIX,
                });
                match machine_host::boot(&*host, machine_spec.clone()).await {
                    Ok(live) => break (root, wired, live),
                    // Only now can the mechanism refuse the network.
                    Err(HostError::Gone(e)) if wired.is_some() => {
                        eprintln!("machine egress: {machine} boots again without a NIC: {e}");
                        egress = None;
                    }
                    Err(e) => return Err(ProviderError(format!("{machine}: boot: {e}"))),
                }
            };
            let running = HostedMachine {
                served: Mutex::new(None),
                live,
                workspace: spec.workspace,
                egress: Mutex::new(wired),
                _root: root,
                guest_timeout: GUEST_TIMEOUT,
            };
            // A machine must not serve a stale workspace.
            if let Err(e) = running.copy("push", mount::push).await {
                running.stop().await;
                return Err(ProviderError(format!("{machine}: {e}")));
            }
            let served = Served::new(serving, machine, Arc::clone(&running.live));
            *running.served.lock().expect("served") = Some(served);
            Ok(Arc::new(running) as Arc<dyn RunningMachine>)
        })
    }
}

struct HostedMachine {
    /// Set once the guest holds the workspace, and given up at stop. First,
    /// so a machine that is dropped is out of reach before it stops.
    served: Mutex<Option<Served>>,
    live: Arc<dyn LiveMachine>,
    /// The directory the machine is mounted over.
    workspace: PathBuf,
    /// Removed at stop, or with the running machine.
    egress: Mutex<Option<Wired>>,
    _root: Root,
    guest_timeout: Duration,
}

impl HostedMachine {
    /// One copy of the workspace, `push` or `pull`, within the timeout. Under
    /// a mechanism that shares the directory there is nothing to copy.
    async fn copy<'a, F>(
        &'a self,
        what: &str,
        copy: impl FnOnce(&'a dyn LiveMachine, &'a Path) -> F,
    ) -> Result<(), ProviderError>
    where
        F: Future<Output = Result<(), HostError>>,
    {
        let timeout = self.guest_timeout;
        match tokio::time::timeout(timeout, copy(&*self.live, &self.workspace)).await {
            Ok(Ok(())) => Ok(()),
            Ok(Err(e)) => Err(ProviderError(format!("guest: {e}"))),
            Err(_) => Err(ProviderError(format!(
                "guest, workspace {what}: did not finish within {timeout:?}"
            ))),
        }
    }
}

impl RunningMachine for HostedMachine {
    fn alive(&self) -> BoxFuture<'_, bool> {
        Box::pin(async {
            let alive = tokio::time::timeout(ALIVE_TIMEOUT, self.live.alive()).await;
            alive.unwrap_or(true)
        })
    }

    fn stop(&self) -> BoxFuture<'_, ()> {
        Box::pin(async move {
            drop(self.served.lock().expect("served").take());
            self.live.stop().await;
            drop(self.egress.lock().expect("egress").take());
        })
    }

    fn pull_workspace(&self) -> BoxFuture<'_, Result<(), ProviderError>> {
        Box::pin(self.copy("pull", mount::pull))
    }
}

#[cfg(test)]
mod tests {
    use cap_std::fs::Dir;
    use machine_host::Grade;
    use machine_host::Mount;
    use machine_proto::Frame;
    use machine_proto::MAX_FRAME_BYTES;
    use machine_proto::MAX_TAR_BYTES;
    use machine_proto::workspace_tar;
    use tokio::io::DuplexStream;

    use super::*;

    /// A machine whose guest answers every channel with `reply`'s frames, or
    /// with nothing at all.
    struct GuestStub {
        mount: Mount,
        reply: Option<fn() -> Vec<Frame>>,
        /// The guest's ends, kept open: a closed channel fails at once.
        held: Mutex<Vec<DuplexStream>>,
    }

    impl LiveMachine for GuestStub {
        fn alive(&self) -> BoxFuture<'_, bool> {
            Box::pin(async { true })
        }

        fn connect(&self, _port: u32) -> BoxFuture<'_, Result<Box<dyn Duplex>, HostError>> {
            Box::pin(async move {
                let (host, mut guest) = tokio::io::duplex(2 * MAX_TAR_BYTES);
                for frame in self.reply.map(|reply| reply()).unwrap_or_default() {
                    aio::send(&mut guest, &frame).await.expect("reply");
                }
                self.held.lock().unwrap().push(guest);
                Ok(Box::new(host) as Box<dyn Duplex>)
            })
        }

        fn mount(&self) -> Mount {
            self.mount
        }

        fn stop(&self) -> BoxFuture<'_, ()> {
            Box::pin(async {})
        }

        fn console_tail(&self) -> BoxFuture<'_, String> {
            Box::pin(async { String::new() })
        }
    }

    /// A host whose machines record their root as they find it, then write
    /// it. Like a real one, it outlives the node's process, and its machines
    /// with it.
    #[derive(Default)]
    struct Scribbler {
        found: Mutex<Vec<Vec<u8>>>,
        /// The machines up, by name.
        up: Mutex<Vec<String>>,
        /// Whether a stop fails, as with a daemon that is down.
        stuck: std::sync::atomic::AtomicBool,
        /// The network each machine was started with.
        networks: Mutex<Vec<Option<Network>>>,
        /// Whether a machine with a network exits at once.
        refuses_networks: std::sync::atomic::AtomicBool,
        /// Whether its machines can have no network, as containers cannot.
        no_network: bool,
    }

    impl Scribbler {
        fn up(&self) -> Vec<String> {
            self.up.lock().unwrap().clone()
        }
    }

    impl MachineHost for Scribbler {
        fn grade(&self) -> Grade {
            Grade::SharedKernel
        }

        fn supports_network(&self) -> bool {
            !self.no_network
        }

        fn start(
            &self,
            spec: MachineSpec,
        ) -> BoxFuture<'static, Result<Arc<dyn LiveMachine>, HostError>> {
            let refuses = self
                .refuses_networks
                .load(std::sync::atomic::Ordering::Relaxed);
            let refused = refuses && spec.network.is_some();
            self.networks.lock().unwrap().push(spec.network);
            let found = std::fs::read(&spec.image).expect("a root");
            self.found.lock().unwrap().push(found);
            std::fs::write(&spec.image, b"scribbled by the guest").expect("write the root");
            if refused {
                return Box::pin(async { Err(HostError::Gone("no such device".into())) });
            }
            self.up.lock().unwrap().push(spec.name.as_str().to_owned());
            let (mount, held) = (Mount::Shared, Mutex::new(Vec::new()));
            let reply = None;
            let live = Arc::new(GuestStub { mount, reply, held });
            Box::pin(async move { Ok(live as Arc<dyn LiveMachine>) })
        }

        fn stop_by_name<'a>(
            &'a self,
            name: &'a MachineName,
        ) -> BoxFuture<'a, Result<(), HostError>> {
            Box::pin(async move {
                if self.stuck.load(std::sync::atomic::Ordering::Relaxed) {
                    return Err(HostError::Mechanism("no daemon".into()));
                }
                self.up.lock().unwrap().retain(|up| up != name.as_str());
                Ok(())
            })
        }
    }

    fn the_box() -> EntityId {
        EntityId::new(crate::MACHINE_TYPE, "box")
    }

    /// Holds nothing: what a test boots, its node already holds.
    struct EmptyStore;

    impl crate::ImageStore for EmptyStore {
        fn open<'a>(
            &'a self,
            image: &'a ImageId,
        ) -> BoxFuture<'a, Result<Box<dyn crate::ImageBytes>, ProviderError>> {
            Box::pin(async move { Err(ProviderError(format!("no {image} in the store"))) })
        }
    }

    /// The images directory beside `roots`, over an empty store.
    fn images(roots: &Path) -> ImageConfig {
        ImageConfig {
            store: Arc::new(EmptyStore),
            dir: roots.parent().expect("a directory").join("images"),
            max_held_bytes: u64::MAX,
        }
    }

    /// An image held by every node whose roots are in `scratch`.
    fn held_image(scratch: &Path) -> PathBuf {
        let bytes = b"the base image";
        let id = ImageId::of(&bytes[..]).expect("read");
        std::fs::create_dir_all(scratch.join("images")).expect("images");
        let path = scratch.join("images").join(id.to_string());
        std::fs::write(&path, bytes).expect("base image");
        path
    }

    async fn provider(host: &Arc<Scribbler>, node: &str, roots: &Path) -> HostedProvider {
        let host = Arc::clone(host) as Arc<dyn MachineHost>;
        let made = HostedProvider::new(host, node, roots, images(roots), None).await;
        made.expect("provider")
    }

    /// Each command a provider ran, as one line.
    type Commands = Arc<Mutex<Vec<String>>>;

    /// A provider that gives its machines egress, and records its commands
    /// instead of running them.
    async fn wired_provider(
        host: &Arc<Scribbler>,
        node: &str,
        roots: &Path,
    ) -> (HostedProvider, Commands) {
        let commands = Commands::default();
        let record = Arc::clone(&commands);
        let run = move |program: &str, args: &[&str], _stdin: &str| {
            let line = format!("{program} {}", args.join(" "));
            record.lock().unwrap().push(line);
            Ok(())
        };
        let pool = "172.31.0.0/24".parse().expect("a pool");
        let config = EgressConfig::new("wan0", pool, Vec::new()).expect("a config");
        let host = Arc::clone(host) as Arc<dyn MachineHost>;
        let (images, run) = (images(roots), Arc::new(run));
        let made = HostedProvider::with_runner(host, node, roots, images, Some(config), run);
        (made.await.expect("provider"), commands)
    }

    /// Boot the box on `node`, then lose the node's process as a SIGKILL
    /// would: nothing is dropped, so nothing is stopped.
    async fn killed_node(host: &Arc<Scribbler>, node: &str, roots: &Path, base: &Path) {
        let provider = provider(host, node, roots).await;
        let running = provider.start(boot_spec(base)).await.expect("boot");
        std::mem::forget(running);
    }

    fn boot_spec(base_image: &Path) -> BootSpec {
        let name = base_image.file_name().expect("a held image");
        BootSpec {
            base_image: name.to_str().expect("UTF-8").parse().expect("an id"),
            workspace: base_image.parent().expect("a directory").to_path_buf(),
            vcpus: 1,
            memory_mib: 64,
            machine: the_box(),
            egress: crate::EgressPolicy::None,
        }
    }

    #[tokio::test]
    async fn every_boot_starts_on_a_fresh_copy_of_the_base_image() {
        let scratch = tempfile::tempdir().expect("tempdir");
        let base = held_image(scratch.path());
        let roots = scratch.path().join("roots");
        let host = Arc::new(Scribbler::default());
        let provider = provider(&host, "n1", &roots).await;
        let count = || std::fs::read_dir(&roots).expect("roots").count();

        for _ in 0..2 {
            let running = provider.start(boot_spec(&base)).await.expect("boot");
            assert_eq!(count(), 1, "a running machine has its root");
            running.stop().await;
            drop(running);
            assert_eq!(count(), 0, "a root is removed with its machine");
        }

        let found = host.found.lock().unwrap();
        assert_eq!(*found, [b"the base image", b"the base image"]);
        let kept = std::fs::read(&base).expect("base image");
        assert_eq!(
            kept, b"the base image",
            "a guest never writes the base image"
        );
    }

    #[tokio::test]
    async fn a_node_without_the_base_image_refuses_it_and_fails_the_boot() {
        let scratch = tempfile::tempdir().expect("tempdir");
        let missing = held_image(scratch.path());
        std::fs::remove_file(&missing).expect("remove");
        let roots = scratch.path().join("roots");
        let host = Arc::new(Scribbler::default());
        let provider = provider(&host, "n1", &roots).await;

        let refused = provider
            .prepare_image(&boot_spec(&missing).base_image)
            .await;
        assert!(refused.expect_err("refused").0.contains("in the store"));
        let Err(failed) = provider.start(boot_spec(&missing)).await else {
            panic!("a boot without its base image must fail");
        };
        assert!(failed.0.contains("root from base image"), "{failed}");
        assert!(host.found.lock().unwrap().is_empty(), "no machine started");
    }

    #[tokio::test]
    async fn a_restarted_node_stops_the_machines_its_killed_process_left() {
        let scratch = tempfile::tempdir().expect("tempdir");
        let base = held_image(scratch.path());
        let host = Arc::new(Scribbler::default());
        let (one, two) = (scratch.path().join("1"), scratch.path().join("2"));
        killed_node(&host, "n1", &one, &base).await;
        let left = host.up();
        // On the same host: another node, and a node 1 of another cluster.
        killed_node(&host, "n2", &two, &base).await;
        killed_node(&host, "n1", &scratch.path().join("other"), &base).await;
        assert_eq!(host.up().len(), 3, "each machine has a name of its own");

        // While the leftover might run, the node does not start, and it
        // tries again the next time.
        let stuck = |on| host.stuck.store(on, std::sync::atomic::Ordering::Relaxed);
        stuck(true);
        let started = HostedProvider::new(host.clone(), "n1", &one, images(&one), None).await;
        assert!(started.is_err_and(|e| e.0.contains("no daemon")));
        stuck(false);
        provider(&host, "n1", &one).await;
        assert_eq!(host.up().len(), 2, "the others' machines run on");
        assert!(!host.up().contains(&left[0]));
        assert_eq!(std::fs::read_dir(&one).expect("roots").count(), 0);
    }

    /// Machine §3.1: a tap that stays would keep the machine's next boot from
    /// a network, and one of another node is in use.
    #[tokio::test]
    async fn a_restarted_node_removes_the_egress_its_killed_process_left() {
        let scratch = tempfile::tempdir().expect("tempdir");
        let base = held_image(scratch.path());
        let host = Arc::new(Scribbler::default());
        let (one, two) = (scratch.path().join("1"), scratch.path().join("2"));
        for (node, roots) in [("n1", &one), ("n2", &two)] {
            let (provider, _) = wired_provider(&host, node, roots).await;
            let running = provider.start(boot_spec(&base)).await.expect("boot");
            std::mem::forget(running);
        }
        let networks = host.networks.lock().unwrap().clone();
        let device = |at: usize| &networks[at].as_ref().expect("a network").host_device;
        let tap = device(0);
        assert_ne!(tap, device(1), "each node has names of its own");

        let (_provider, commands) = wired_provider(&host, "n1", &one).await;
        let table = format!("egress_{}", tap.replace('-', "_"));
        assert_eq!(
            *commands.lock().unwrap(),
            [
                format!("nft delete table inet {table}"),
                format!("ip link del {tap}")
            ]
        );
    }

    /// Machine §5.2: the machine is told the addresses its device was given.
    #[tokio::test]
    async fn a_machine_with_egress_is_started_with_its_network() {
        let scratch = tempfile::tempdir().expect("tempdir");
        let base = held_image(scratch.path());
        let host = Arc::new(Scribbler::default());
        let (provider, commands) = wired_provider(&host, "n1", &scratch.path().join("1")).await;

        let _running = provider.start(boot_spec(&base)).await.expect("boot");
        let network = host.networks.lock().unwrap()[0].clone().expect("a network");
        assert_eq!(network.guest.to_string(), "172.31.0.2");
        assert_eq!(network.gateway.to_string(), "172.31.0.1");
        assert_eq!(network.prefix, 30);
        let tap = network.host_device;
        assert_eq!(
            commands.lock().unwrap()[..2],
            [
                format!("ip tuntap add dev {tap} mode tap"),
                format!("ip addr add 172.31.0.1/30 dev {tap}")
            ]
        );
    }

    /// Machine §5.2: a node whose mechanism supports no network boots its
    /// machines without one, and touches nothing of its host's network.
    #[tokio::test]
    async fn a_host_without_networks_boots_its_machines_without_one() {
        let scratch = tempfile::tempdir().expect("tempdir");
        let base = held_image(scratch.path());
        let roots = scratch.path().join("1");
        let host = Arc::new(Scribbler {
            no_network: true,
            ..Scribbler::default()
        });
        killed_node(&host, "n1", &roots, &base).await;

        let (provider, commands) = wired_provider(&host, "n1", &roots).await;
        let _running = provider.start(boot_spec(&base)).await.expect("boot");
        assert_eq!(*host.networks.lock().unwrap(), [None, None]);
        assert!(commands.lock().unwrap().is_empty());
    }

    /// Machine §5.2: egress never fails a boot, the mechanism's own refusal of
    /// the network included.
    #[tokio::test]
    async fn a_machine_whose_network_is_refused_boots_without_one() {
        let scratch = tempfile::tempdir().expect("tempdir");
        let base = held_image(scratch.path());
        let host = Arc::new(Scribbler::default());
        host.refuses_networks
            .store(true, std::sync::atomic::Ordering::Relaxed);
        let (provider, commands) = wired_provider(&host, "n1", &scratch.path().join("1")).await;

        let running = provider.start(boot_spec(&base)).await.expect("boot");
        let networks = host.networks.lock().unwrap().clone();
        let tap = &networks[0].as_ref().expect("a network").host_device;
        assert_eq!(networks[1..], [None]);
        let found = host.found.lock().unwrap().clone();
        assert_eq!(found[1], b"the base image", "on a fresh root");
        let removed = format!("ip link del {tap}");
        assert!(commands.lock().unwrap().contains(&removed));
        assert_eq!(host.up().len(), 1);
        running.stop().await;
    }

    #[tokio::test]
    async fn a_node_reaches_only_the_machines_its_process_started() {
        let scratch = tempfile::tempdir().expect("tempdir");
        let base = held_image(scratch.path());
        let roots = scratch.path().join("roots");
        let host = Arc::new(Scribbler::default());
        let provider = provider(&host, "n1", &roots).await;
        let gone = |reached: Result<_, HostError>| matches!(reached, Err(HostError::Gone(_)));

        // Up under the box's name, and not started by this process.
        let name = MachineName::on_node("n1", &provider.local_id(&the_box()));
        host.up.lock().unwrap().push(name.as_str().to_owned());
        assert!(gone(provider.connect_guest(&the_box()).await.map(drop)));

        let first = provider.start(boot_spec(&base)).await.expect("boot");
        provider.connect_guest(&the_box()).await.expect("reached");
        // The end of a replaced machine leaves its successor in reach.
        let second = provider.start(boot_spec(&base)).await.expect("boot");
        first.stop().await;
        drop(first);
        provider.connect_guest(&the_box()).await.expect("reached");
        // Discarded without a stop, it is out of reach all the same.
        drop(second);
        assert!(gone(provider.connect_guest(&the_box()).await.map(drop)));
    }

    /// A workspace holding one file, and a running machine over it whose machine
    /// holds it as `mount` and whose guest answers `reply`.
    fn fixture(
        mount: Mount,
        reply: Option<fn() -> Vec<Frame>>,
    ) -> (tempfile::TempDir, Arc<GuestStub>, HostedMachine) {
        let workspace = tempfile::tempdir().expect("tempdir");
        std::fs::write(workspace.path().join("notes.txt"), b"committed").expect("seed");
        let held = Mutex::new(Vec::new());
        let guest = Arc::new(GuestStub { mount, reply, held });
        let running = HostedMachine {
            served: Mutex::new(None),
            live: guest.clone(),
            workspace: workspace.path().to_path_buf(),
            egress: Mutex::new(None),
            _root: Root(workspace.path().join("no-root.img")),
            guest_timeout: match reply {
                Some(_) => GUEST_TIMEOUT,
                None => Duration::from_millis(50),
            },
        };
        (workspace, guest, running)
    }

    /// The outcome of a pull from a machine that copies, and whether the
    /// workspace still holds its file.
    async fn pull(reply: Option<fn() -> Vec<Frame>>) -> (Result<(), ProviderError>, bool) {
        let (workspace, _guest, running) = fixture(Mount::Copied, reply);
        let pulled = running.pull_workspace().await;
        (pulled, workspace.path().join("notes.txt").exists())
    }

    #[test]
    fn the_sync_cap_is_the_workspace_facets_tree_cap() {
        assert_eq!(MAX_TAR_BYTES as u64, entity::facet::MAX_TREE_BYTES);
    }

    #[tokio::test]
    async fn a_push_sends_the_workspace_as_a_tar() {
        let (workspace, guest, running) =
            fixture(Mount::Copied, Some(|| vec![Frame::ExitStatus(0)]));
        running.copy("push", mount::push).await.expect("push");

        let mut channel = guest.held.lock().unwrap().pop().expect("a channel");
        let kind = aio::accept(&mut channel).await.expect("header");
        assert_eq!(kind, ChannelRequest::WorkspacePush);
        let mut sent = Vec::new();
        loop {
            match aio::recv(&mut channel).await.expect("frame") {
                Frame::Data(bytes) => sent.extend_from_slice(&bytes),
                Frame::Eof => break,
                other => panic!("unexpected {other:?}"),
            }
        }
        let dir =
            Dir::open_ambient_dir(workspace.path(), cap_std::ambient_authority()).expect("open");
        assert_eq!(sent, workspace_tar::pack(&dir).expect("tar"));
    }

    #[tokio::test]
    async fn a_shared_workspace_is_never_copied() {
        // A silent guest: any exchange with it would fail.
        let (workspace, guest, running) = fixture(Mount::Shared, None);
        running.copy("push", mount::push).await.expect("push");
        running.pull_workspace().await.expect("pull");
        assert!(guest.held.lock().unwrap().is_empty(), "no channel opened");
        assert!(workspace.path().join("notes.txt").exists());
    }

    #[tokio::test]
    async fn a_pull_replaces_the_workspace_with_the_guests() {
        // An empty tar, in two frames: the guest's workspace is empty.
        let reply = || {
            let zeros = || Frame::Data(vec![0; 512]);
            vec![zeros(), zeros(), Frame::Eof, Frame::ExitStatus(0)]
        };
        let (pulled, kept) = pull(Some(reply)).await;
        pulled.expect("pull");
        assert!(!kept);
    }

    #[tokio::test]
    async fn a_refused_pull_carries_the_guests_stderr_and_touches_nothing() {
        let reply = || vec![Frame::Stderr(b"disk full".to_vec()), Frame::ExitStatus(1)];
        let (pulled, kept) = pull(Some(reply)).await;
        assert!(pulled.expect_err("refused").0.contains("disk full"));
        assert!(kept);
    }

    #[tokio::test]
    async fn a_pull_over_the_cap_touches_nothing() {
        let reply = || {
            vec![
                Frame::Data(vec![0; MAX_FRAME_BYTES - 1]);
                MAX_TAR_BYTES / (MAX_FRAME_BYTES - 1) + 1
            ]
        };
        let (pulled, kept) = pull(Some(reply)).await;
        assert!(pulled.expect_err("over the cap").0.contains("cap"));
        assert!(kept);
    }

    #[tokio::test]
    async fn a_silent_agent_fails_the_pull_within_the_bound_and_touches_nothing() {
        let (pulled, kept) = pull(None).await;
        assert!(pulled.expect_err("silent").0.contains("did not finish"));
        assert!(kept);
    }
}
