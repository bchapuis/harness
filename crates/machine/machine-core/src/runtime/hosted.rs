//! The production runtime (machine-host §3.1): a machine held through a
//! [`MachineHost`], over the workspace facet's directory as its mount
//! (machine-host §3.3).
//!
//! The guest's drive is a copy of its base image, made at boot and removed
//! with the runtime, so a root never outlives its machine. Where the
//! mechanism copies the workspace, the copy moves through the guest agent.
//! The agent ships in the user's own image, so every exchange with it is
//! bounded in size and in time: an agent that stops answering costs a capture
//! its workspace delta, never the alarm that is the session lease.

use std::io;
use std::path::Path;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::Mutex;
use std::time::Duration;

use actor_core::BoxFuture;
use entity::EntityName;
use entity::facet::BlobId;
use machine_host::Duplex;
use machine_host::GuestError;
use machine_host::GuestKey;
use machine_host::GuestSpec;
use machine_host::MachineGuest;
use machine_host::MachineHost;
use machine_host::Tap;
use machine_host::container::ContainerHost;
use machine_host::microvm::MicroVmHost;
use machine_host::mount;
use machine_proto::AGENT_PORT;
use machine_proto::ChannelKind;
use machine_proto::aio;

use super::BootSpec;
use super::MachineRuntime;
use super::MachineRuntimeProvider;
use super::RuntimeError;
use crate::net::Egress;
use crate::net::EgressConfig;
use crate::net::Wired;

/// A microVM boots the image's own init from its first drive.
const BOOT_ARGS: &str = "console=ttyS0 reboot=k panic=1 pci=off quiet root=/dev/vda rw";

/// Names the machines of persistent machines apart from any other on the host.
const GUEST_PREFIX: &str = "harness-machine";

/// How long a boot may take to answer: a full distribution's init is slow.
const READY_TIMEOUT: Duration = Duration::from_secs(60);

/// The bound on one copy of the workspace, several times what a full one
/// needs over a slow channel.
const AGENT_TIMEOUT: Duration = Duration::from_secs(30);

/// Firecracker microVMs, from the VMM binary and a guest kernel.
pub fn microvm_host(
    binary: impl Into<PathBuf>,
    kernel: impl Into<PathBuf>,
) -> Arc<dyn MachineHost> {
    Arc::new(MicroVmHost::new(binary, kernel, BOOT_ARGS, GUEST_PREFIX))
}

/// Containers of `runner_image`, which mounts a machine's root and runs its
/// agent (`guest/machine-docker`).
pub fn container_host(
    cli: impl Into<String>,
    runner_image: impl Into<String>,
) -> Arc<dyn MachineHost> {
    Arc::new(ContainerHost::new(cli, GUEST_PREFIX).with_runner_image(runner_image))
}

/// Boots a node's machines on its [`MachineHost`], and reaches their agents.
/// One value does both because both must give a machine the same name.
pub struct HostedRuntimeProvider {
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

impl HostedRuntimeProvider {
    /// `node` scopes the machines' names, and `roots` is the directory, this
    /// node's own, that holds each running machine's root. One gets a network
    /// device only with an `egress` configuration and a host that accepts a
    /// tap.
    pub fn new(
        host: Arc<dyn MachineHost>,
        node: impl Into<String>,
        roots: impl Into<PathBuf>,
        egress: Option<EgressConfig>,
    ) -> HostedRuntimeProvider {
        let egress = egress.filter(|_| host.accepts_tap()).map(Egress::new);
        let (node, roots) = (node.into(), roots.into());
        // No machine of this node runs yet, so a root found here is one a
        // crashed node left behind.
        let _ = std::fs::remove_dir_all(&roots);
        HostedRuntimeProvider {
            host,
            node,
            roots,
            egress,
        }
    }

    /// The machine's name on this node: a digest, because the entity's may
    /// hold characters a path or a container name cannot.
    fn guest_name(machine: &EntityName) -> String {
        BlobId::of(machine.to_string().as_bytes()).to_string()
    }

    fn guest_key(&self, machine: &EntityName) -> GuestKey {
        GuestKey::on_node(&self.node, &Self::guest_name(machine))
    }

    /// A stream to `machine`'s guest agent, from the name alone, on which the
    /// caller opens a channel. [`GuestError::Gone`] when no machine of that
    /// entity runs on this node.
    pub async fn agent(&self, machine: &EntityName) -> Result<Box<dyn Duplex>, GuestError> {
        let key = self.guest_key(machine);
        self.host.connect_by_key(&key, AGENT_PORT).await
    }

    /// Open a channel of `kind` to `machine`'s guest agent.
    pub async fn open_channel(
        &self,
        machine: &EntityName,
        kind: &ChannelKind,
    ) -> Result<Box<dyn Duplex>, GuestError> {
        let mut channel = self.agent(machine).await?;
        let opened = aio::open(&mut channel, kind).await;
        opened.map_err(|e| GuestError::Host(format!("{machine}: channel header: {e}")))?;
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

impl MachineRuntimeProvider for HostedRuntimeProvider {
    fn check_image(&self, base_image: &str) -> Result<(), RuntimeError> {
        match Path::new(base_image).is_file() {
            true => Ok(()),
            false => Err(RuntimeError(format!(
                "base image {base_image}: not a file on this node"
            ))),
        }
    }

    fn boot(
        &self,
        spec: BootSpec,
    ) -> BoxFuture<'static, Result<Arc<dyn MachineRuntime>, RuntimeError>> {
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
        let root = self.roots.join(Self::guest_name(&machine) + ".img");
        let guest_spec = GuestSpec {
            key: self.guest_key(&machine),
            disk: root.clone(),
            workspace: spec.workspace.clone(),
            vcpus: spec.vcpus,
            mem_mib: spec.mem_mib,
            tap: wired.as_ref().map(|wired| Tap {
                device: wired.tap.clone(),
                guest_mac: wired.guest_mac.clone(),
                boot_arg: wired.boot_arg.clone(),
            }),
        };
        // `wired` moves into the future and from there into the runtime, so
        // a failed boot removes the egress it installed, and its root with it.
        Box::pin(async move {
            let base_image = PathBuf::from(spec.base_image);
            let copied = fresh_root(base_image.clone(), root).await;
            let root = copied.map_err(|e| {
                RuntimeError(format!(
                    "{machine}: root from base image {}: {e}",
                    base_image.display()
                ))
            })?;
            let started = host.start(guest_spec).await;
            let guest = started.map_err(|e| RuntimeError(format!("{machine}: boot: {e}")))?;
            if let Err(e) = machine_host::wait_ready(&*guest, AGENT_PORT, READY_TIMEOUT).await {
                // The console is the guest's own account of why: a kernel
                // panic, a root that would not mount, an image with no agent.
                let console = guest.console_tail().await;
                guest.stop().await;
                return Err(RuntimeError(format!(
                    "{machine}: {e}; guest said: {console}"
                )));
            }
            let runtime = HostedRuntime {
                guest,
                workspace: spec.workspace,
                egress: Mutex::new(wired),
                _root: root,
                agent_timeout: AGENT_TIMEOUT,
            };
            // A machine must not serve a stale workspace.
            if let Err(e) = runtime.copy("push", mount::push).await {
                runtime.kill().await;
                return Err(RuntimeError(format!("{machine}: {e}")));
            }
            Ok(Arc::new(runtime) as Arc<dyn MachineRuntime>)
        })
    }
}

struct HostedRuntime {
    guest: Arc<dyn MachineGuest>,
    /// The directory the machine is mounted over.
    workspace: PathBuf,
    /// Removed at kill, or with the runtime.
    egress: Mutex<Option<Wired>>,
    _root: Root,
    agent_timeout: Duration,
}

impl HostedRuntime {
    /// One copy of the workspace, `push` or `pull`, within the timeout. Under
    /// a mechanism that shares the directory there is nothing to copy.
    async fn copy<'a, F>(
        &'a self,
        what: &str,
        copy: impl FnOnce(&'a dyn MachineGuest, &'a Path) -> F,
    ) -> Result<(), RuntimeError>
    where
        F: Future<Output = Result<(), GuestError>>,
    {
        let timeout = self.agent_timeout;
        match tokio::time::timeout(timeout, copy(&*self.guest, &self.workspace)).await {
            Ok(Ok(())) => Ok(()),
            Ok(Err(e)) => Err(RuntimeError(format!("guest agent: {e}"))),
            Err(_) => Err(RuntimeError(format!(
                "guest agent, workspace {what}: did not finish within {timeout:?}"
            ))),
        }
    }
}

impl MachineRuntime for HostedRuntime {
    fn kill(&self) -> BoxFuture<'_, ()> {
        Box::pin(async move {
            self.guest.stop().await;
            drop(self.egress.lock().expect("egress").take());
        })
    }

    fn pull_ws(&self) -> BoxFuture<'_, Result<(), RuntimeError>> {
        Box::pin(self.copy("pull", mount::pull))
    }
}

#[cfg(test)]
mod tests {
    use cap_std::fs::Dir;
    use machine_host::MachineIsolation;
    use machine_host::Mount;
    use machine_host::ws_sync;
    use machine_proto::Frame;
    use machine_proto::MAX_FRAME;
    use machine_proto::MAX_TAR;
    use tokio::io::DuplexStream;

    use super::*;

    /// A guest whose agent answers every channel with `reply`'s frames, or
    /// with nothing at all.
    struct Agent {
        mount: Mount,
        reply: Option<fn() -> Vec<Frame>>,
        /// The agent's ends, kept open: a closed channel fails at once.
        held: Mutex<Vec<DuplexStream>>,
    }

    impl MachineGuest for Agent {
        fn alive(&self) -> BoxFuture<'_, bool> {
            Box::pin(async { true })
        }

        fn connect(&self, _port: u32) -> BoxFuture<'_, Result<Box<dyn Duplex>, GuestError>> {
            Box::pin(async move {
                let (host, mut agent) = tokio::io::duplex(2 * MAX_TAR);
                for frame in self.reply.map(|reply| reply()).unwrap_or_default() {
                    aio::send(&mut agent, &frame).await.expect("reply");
                }
                self.held.lock().unwrap().push(agent);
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
        fn isolation(&self) -> MachineIsolation {
            MachineIsolation::Container
        }

        fn start(
            &self,
            spec: GuestSpec,
        ) -> BoxFuture<'static, Result<Arc<dyn MachineGuest>, GuestError>> {
            let found = std::fs::read(&spec.disk).expect("a root");
            self.found.lock().unwrap().push(found);
            std::fs::write(&spec.disk, b"scribbled by the guest").expect("write the root");
            let (mount, held) = (Mount::Shared, Mutex::new(Vec::new()));
            let reply = None;
            let guest = Arc::new(Agent { mount, reply, held });
            Box::pin(async move { Ok(guest as Arc<dyn MachineGuest>) })
        }

        fn connect_by_key<'a>(
            &'a self,
            _key: &'a GuestKey,
            _port: u32,
        ) -> BoxFuture<'a, Result<Box<dyn Duplex>, GuestError>> {
            Box::pin(async { Err(GuestError::Gone("no such machine".into())) })
        }
    }

    fn boot_spec(base_image: &Path) -> BootSpec {
        BootSpec {
            base_image: base_image.to_str().expect("a UTF-8 path").to_owned(),
            workspace: base_image.parent().expect("a directory").to_path_buf(),
            vcpus: 1,
            mem_mib: 64,
            machine: EntityName::new(crate::MACHINE_TYPE, "box"),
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
        let provider = HostedRuntimeProvider::new(host.clone(), "n1", &roots, None);
        let count = || std::fs::read_dir(&roots).expect("roots").count();

        for _ in 0..2 {
            let runtime = provider.boot(boot_spec(&base)).await.expect("boot");
            assert_eq!(count(), 1, "a running machine has its root");
            runtime.kill().await;
            drop(runtime);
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
        let provider = HostedRuntimeProvider::new(host.clone(), "n1", &roots, None);

        let refused = provider.check_image(missing.to_str().expect("UTF-8"));
        assert!(refused.expect_err("refused").0.contains("not a file"));
        let Err(failed) = provider.boot(boot_spec(&missing)).await else {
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
        let _provider = HostedRuntimeProvider::new(host, "n1", &roots, None);
        assert!(!roots.join("stale.img").exists());
    }

    /// A workspace holding one file, and a runtime over it whose machine
    /// holds it as `mount` and whose agent answers `reply`.
    fn fixture(
        mount: Mount,
        reply: Option<fn() -> Vec<Frame>>,
    ) -> (tempfile::TempDir, Arc<Agent>, HostedRuntime) {
        let ws = tempfile::tempdir().expect("tempdir");
        std::fs::write(ws.path().join("notes.txt"), b"committed").expect("seed");
        let held = Mutex::new(Vec::new());
        let agent = Arc::new(Agent { mount, reply, held });
        let runtime = HostedRuntime {
            guest: agent.clone(),
            workspace: ws.path().to_path_buf(),
            egress: Mutex::new(None),
            _root: Root(ws.path().join("no-root.img")),
            agent_timeout: match reply {
                Some(_) => AGENT_TIMEOUT,
                None => Duration::from_millis(50),
            },
        };
        (ws, agent, runtime)
    }

    /// The outcome of a pull from a machine that copies, and whether the
    /// workspace still holds its file.
    async fn pull(reply: Option<fn() -> Vec<Frame>>) -> (Result<(), RuntimeError>, bool) {
        let (ws, _agent, runtime) = fixture(Mount::Copied, reply);
        let pulled = runtime.pull_ws().await;
        (pulled, ws.path().join("notes.txt").exists())
    }

    #[test]
    fn the_sync_cap_is_the_workspace_facets_tree_cap() {
        assert_eq!(MAX_TAR as u64, entity::facet::MAX_TREE_BYTES);
    }

    #[tokio::test]
    async fn a_push_sends_the_workspace_as_a_tar() {
        let (ws, agent, runtime) = fixture(Mount::Copied, Some(|| vec![Frame::ExitStatus(0)]));
        runtime.copy("push", mount::push).await.expect("push");

        let mut channel = agent.held.lock().unwrap().pop().expect("a channel");
        let kind = aio::accept(&mut channel).await.expect("header");
        assert_eq!(kind, ChannelKind::WsPush);
        let mut sent = Vec::new();
        loop {
            match aio::recv(&mut channel).await.expect("frame") {
                Frame::Data(bytes) => sent.extend_from_slice(&bytes),
                Frame::Eof => break,
                other => panic!("unexpected {other:?}"),
            }
        }
        let dir = Dir::open_ambient_dir(ws.path(), cap_std::ambient_authority()).expect("open");
        assert_eq!(sent, ws_sync::tar_workspace(&dir).expect("tar"));
    }

    #[tokio::test]
    async fn a_shared_workspace_is_never_copied() {
        // A silent agent: any exchange with it would fail.
        let (ws, agent, runtime) = fixture(Mount::Shared, None);
        runtime.copy("push", mount::push).await.expect("push");
        runtime.pull_ws().await.expect("pull");
        assert!(agent.held.lock().unwrap().is_empty(), "no channel opened");
        assert!(ws.path().join("notes.txt").exists());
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
    async fn a_refused_pull_carries_the_agents_stderr_and_touches_nothing() {
        let reply = || vec![Frame::Stderr(b"disk full".to_vec()), Frame::ExitStatus(1)];
        let (pulled, kept) = pull(Some(reply)).await;
        assert!(pulled.expect_err("refused").0.contains("disk full"));
        assert!(kept);
    }

    #[tokio::test]
    async fn a_pull_over_the_cap_touches_nothing() {
        let reply = || vec![Frame::Data(vec![0; MAX_FRAME - 1]); MAX_TAR / (MAX_FRAME - 1) + 1];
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
