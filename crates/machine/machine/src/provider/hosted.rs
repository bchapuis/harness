//! The production provider (machine-host §3.1): a machine held through a
//! [`MachineHost`], over the workspace facet's directory as its mount
//! (machine-host §3.3).
//!
//! The guest's drive is a copy of its base image, made at boot and removed
//! with the running machine, so a root never outlives its machine. Where the
//! mechanism copies the workspace, the copy moves through the guest.
//! `machine-guest` ships in the user's own image, so every exchange with it is
//! bounded in size and in time: a guest that stops answering costs a capture
//! its workspace delta, never the alarm that is the session lease.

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
use machine_host::HostError;
use machine_host::LiveMachine;
use machine_host::MachineHost;
use machine_host::MachineName;
use machine_host::MachineSpec;
use machine_host::Tap;
use machine_host::container::ContainerHost;
use machine_host::microvm::MicroVmHost;
use machine_host::mount;
use machine_proto::ChannelRequest;
use machine_proto::GUEST_PORT;
use machine_proto::aio;

use super::BootSpec;
use super::MachineProvider;
use super::ProviderError;
use super::RunningMachine;
use crate::egress::Egress;
use crate::egress::EgressConfig;
use crate::egress::Wired;

/// A microVM boots the image's own init from its first drive.
const BOOT_ARGS: &str = "console=ttyS0 reboot=k panic=1 pci=off quiet root=/dev/vda rw";

/// Names the machines of persistent machines apart from any other on the host.
const NAME_PREFIX: &str = "machine";

/// How long a boot may take to answer: a full distribution's init is slow.
const GUEST_READY_TIMEOUT: Duration = Duration::from_secs(60);

/// The bound on one copy of the workspace, several times what a full one
/// needs over a slow channel.
const GUEST_TIMEOUT: Duration = Duration::from_secs(30);

/// Firecracker microVMs, from the VMM binary and a guest kernel.
pub fn microvm_host(
    binary: impl Into<PathBuf>,
    kernel: impl Into<PathBuf>,
) -> Arc<dyn MachineHost> {
    Arc::new(MicroVmHost::new(binary, kernel, BOOT_ARGS, NAME_PREFIX))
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
    egress: Option<Arc<Egress>>,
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
    /// node's own, that holds each running machine's root. One gets a network
    /// device only with an `egress` configuration and a host that accepts a
    /// tap.
    pub fn new(
        host: Arc<dyn MachineHost>,
        node: impl Into<String>,
        roots: impl Into<PathBuf>,
        egress: Option<EgressConfig>,
    ) -> HostedProvider {
        let egress = egress.filter(|_| host.accepts_tap()).map(Egress::new);
        let (node, roots) = (node.into(), roots.into());
        // No machine of this node runs yet, so a root found here is one a
        // crashed node left behind.
        let _ = std::fs::remove_dir_all(&roots);
        HostedProvider {
            host,
            node,
            roots,
            egress,
        }
    }

    /// A digest of the entity's id, which the machine's name on this node and its
    /// root file use: the id may hold characters a path or a container name cannot.
    fn entity_digest(machine: &EntityId) -> String {
        BlobId::of(machine.to_string().as_bytes()).to_string()
    }

    fn machine_name(&self, machine: &EntityId) -> MachineName {
        MachineName::on_node(&self.node, &Self::entity_digest(machine))
    }

    /// A stream to `machine`'s guest, from the name alone, on which the
    /// caller opens a channel. [`HostError::Gone`] when no machine of that
    /// entity runs on this node.
    pub async fn connect_guest(&self, machine: &EntityId) -> Result<Box<dyn Duplex>, HostError> {
        let name = self.machine_name(machine);
        self.host.connect_by_name(&name, GUEST_PORT).await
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
    fn check_image(&self, base_image: &str) -> Result<(), ProviderError> {
        match Path::new(base_image).is_file() {
            true => Ok(()),
            false => Err(ProviderError(format!(
                "base image {base_image}: not a file on this node"
            ))),
        }
    }

    fn start(
        &self,
        spec: BootSpec,
    ) -> BoxFuture<'static, Result<Arc<dyn RunningMachine>, ProviderError>> {
        let host = Arc::clone(&self.host);
        let machine = spec.machine;
        // A machine whose egress cannot be installed boots without a network
        // device: egress never fails a boot.
        let wired = self.egress.as_ref().and_then(|egress| {
            let wired = egress.wire(&machine, &spec.egress);
            wired
                .inspect_err(|e| eprintln!("machine egress: {machine} boots without a NIC: {e}"))
                .ok()
        });
        let root = self.roots.join(Self::entity_digest(&machine) + ".img");
        let machine_spec = MachineSpec {
            name: self.machine_name(&machine),
            image: root.clone(),
            workspace: spec.workspace.clone(),
            vcpus: spec.vcpus,
            memory_mib: spec.memory_mib,
            tap: wired.as_ref().map(|wired| Tap {
                device: wired.tap.clone(),
                guest_mac: wired.guest_mac.clone(),
                boot_arg: wired.boot_arg.clone(),
            }),
        };
        // `wired` moves into the future and from there into the running machine, so
        // a failed boot removes the egress it installed, and its root with it.
        Box::pin(async move {
            let base_image = PathBuf::from(spec.base_image);
            let copied = fresh_root(base_image.clone(), root).await;
            let root = copied.map_err(|e| {
                ProviderError(format!(
                    "{machine}: root from base image {}: {e}",
                    base_image.display()
                ))
            })?;
            let started = host.start(machine_spec).await;
            let live = started.map_err(|e| ProviderError(format!("{machine}: boot: {e}")))?;
            if let Err(e) = machine_host::wait_ready(&*live, GUEST_PORT, GUEST_READY_TIMEOUT).await
            {
                // The console is the guest's own account of why: a kernel
                // panic, a root that would not mount, an image with no `machine-guest`.
                let console = live.console_tail().await;
                live.stop().await;
                return Err(ProviderError(format!(
                    "{machine}: {e}; guest said: {console}"
                )));
            }
            let running = HostedMachine {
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
            Ok(Arc::new(running) as Arc<dyn RunningMachine>)
        })
    }
}

struct HostedMachine {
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
    fn stop(&self) -> BoxFuture<'_, ()> {
        Box::pin(async move {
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
    /// it.
    #[derive(Default)]
    struct Scribbler {
        found: Mutex<Vec<Vec<u8>>>,
    }

    impl MachineHost for Scribbler {
        fn grade(&self) -> Grade {
            Grade::SharedKernel
        }

        fn start(
            &self,
            spec: MachineSpec,
        ) -> BoxFuture<'static, Result<Arc<dyn LiveMachine>, HostError>> {
            let found = std::fs::read(&spec.image).expect("a root");
            self.found.lock().unwrap().push(found);
            std::fs::write(&spec.image, b"scribbled by the guest").expect("write the root");
            let (mount, held) = (Mount::Shared, Mutex::new(Vec::new()));
            let reply = None;
            let live = Arc::new(GuestStub { mount, reply, held });
            Box::pin(async move { Ok(live as Arc<dyn LiveMachine>) })
        }

        fn connect_by_name<'a>(
            &'a self,
            _name: &'a MachineName,
            _port: u32,
        ) -> BoxFuture<'a, Result<Box<dyn Duplex>, HostError>> {
            Box::pin(async { Err(HostError::Gone("no such machine".into())) })
        }
    }

    fn boot_spec(base_image: &Path) -> BootSpec {
        BootSpec {
            base_image: base_image.to_str().expect("a UTF-8 path").to_owned(),
            workspace: base_image.parent().expect("a directory").to_path_buf(),
            vcpus: 1,
            memory_mib: 64,
            machine: EntityId::new(crate::MACHINE_TYPE, "box"),
            egress: crate::EgressPolicy::None,
        }
    }

    #[tokio::test]
    async fn every_boot_starts_on_a_fresh_copy_of_the_base_image() {
        let scratch = tempfile::tempdir().expect("tempdir");
        let base = scratch.path().join("base.img");
        std::fs::write(&base, b"the base image").expect("base image");
        let roots = scratch.path().join("roots");
        let host = Arc::new(Scribbler::default());
        let provider = HostedProvider::new(host.clone(), "n1", &roots, None);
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
        let missing = scratch.path().join("missing.img");
        let roots = scratch.path().join("roots");
        let host = Arc::new(Scribbler::default());
        let provider = HostedProvider::new(host.clone(), "n1", &roots, None);

        let refused = provider.check_image(missing.to_str().expect("UTF-8"));
        assert!(refused.expect_err("refused").0.contains("not a file"));
        let Err(failed) = provider.start(boot_spec(&missing)).await else {
            panic!("a boot without its base image must fail");
        };
        assert!(failed.0.contains("root from base image"), "{failed}");
        assert!(host.found.lock().unwrap().is_empty(), "no machine started");
    }

    #[test]
    fn a_new_provider_clears_the_roots_a_crashed_node_left() {
        let scratch = tempfile::tempdir().expect("tempdir");
        let roots = scratch.path().join("roots");
        std::fs::create_dir(&roots).expect("roots");
        std::fs::write(roots.join("stale.img"), b"left behind").expect("stale root");
        let host = Arc::new(Scribbler::default());
        let _provider = HostedProvider::new(host, "n1", &roots, None);
        assert!(!roots.join("stale.img").exists());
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
