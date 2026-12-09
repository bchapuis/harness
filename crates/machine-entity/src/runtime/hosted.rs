//! The production runtime (machine §3.2): a guest held through a
//! [`MachineHost`], its workspace synced through the guest agent (machine
//! §3.3).
//!
//! The guest's drive is the disk facet's image, written in place. The agent
//! ships in the user's own image, so every exchange with it is bounded in
//! size and in time: an agent that stops answering costs a capture its
//! workspace delta, never the alarm that is the session lease.

use std::io;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::Mutex;
use std::time::Duration;

use actor_core::BoxFuture;
use cap_std::fs::Dir;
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
use machine_host::vsock;
use machine_host::ws_sync;
use machine_proto::AGENT_PORT;
use machine_proto::ChannelKind;
use machine_proto::Frame;
use machine_proto::MAX_FRAME;
use machine_proto::MAX_TAR;

use super::BootSpec;
use super::MachineRuntime;
use super::MachineRuntimeProvider;
use super::RuntimeError;
use crate::net::Egress;
use crate::net::EgressConfig;
use crate::net::Wired;

/// A microVM boots the image's own init from its first drive.
const BOOT_ARGS: &str = "console=ttyS0 reboot=k panic=1 pci=off quiet root=/dev/vda rw";

/// Names machine guests apart from any other guest on the host.
const GUEST_PREFIX: &str = "harness-machine";

/// How long a boot may take to answer: a full distribution's init is slow.
const READY_TIMEOUT: Duration = Duration::from_secs(60);

/// The bound on one workspace exchange, several times what a full workspace
/// needs over a slow channel.
const AGENT_TIMEOUT: Duration = Duration::from_secs(30);

/// A data frame's payload, well under [`MAX_FRAME`].
const CHUNK: usize = 256 * 1024;

/// Firecracker microVMs, from the VMM binary and a guest kernel.
pub fn microvm_host(
    binary: impl Into<PathBuf>,
    kernel: impl Into<PathBuf>,
) -> Arc<dyn MachineHost> {
    Arc::new(MicroVmHost::new(binary, kernel, BOOT_ARGS, GUEST_PREFIX))
}

/// Containers of `runner_image`, which mounts a machine's disk and runs its
/// agent (`guest/machine-docker`).
pub fn container_host(
    cli: impl Into<String>,
    runner_image: impl Into<String>,
) -> Arc<dyn MachineHost> {
    Arc::new(ContainerHost::new(cli, GUEST_PREFIX).with_runner_image(runner_image))
}

/// The guest's name: a digest, because a machine's name may hold characters
/// a path or a container name cannot.
fn guest_key(node: &str, machine: &EntityName) -> GuestKey {
    let digest = BlobId::of(machine.to_string().as_bytes());
    GuestKey::new(node, digest.to_string())
}

/// Open a channel of `kind` to `machine`'s guest agent on `node`, from the
/// name alone. [`GuestError::Gone`] when no guest of that machine runs here.
pub async fn open_channel(
    host: &dyn MachineHost,
    node: &str,
    machine: &EntityName,
    kind: &ChannelKind,
) -> Result<Box<dyn Duplex>, GuestError> {
    let key = guest_key(node, machine);
    let mut channel = host.connect_by_key(&key, AGENT_PORT).await?;
    let sent = vsock::send_frame(&mut channel, &kind.header()).await;
    sent.map_err(|e| GuestError::Host(format!("{machine}: channel header: {e}")))?;
    Ok(channel)
}

/// Boots a node's machines on its [`MachineHost`].
pub struct HostedRuntimeProvider {
    host: Arc<dyn MachineHost>,
    node: String,
    egress: Option<Arc<Egress>>,
}

impl HostedRuntimeProvider {
    /// `node` scopes the guests' names. Guests get a network device only with
    /// an `egress` configuration and a host that accepts a tap.
    pub fn new(
        host: Arc<dyn MachineHost>,
        node: impl Into<String>,
        egress: Option<EgressConfig>,
    ) -> HostedRuntimeProvider {
        let egress = egress.filter(|_| host.accepts_tap()).map(Egress::new);
        let node = node.into();
        HostedRuntimeProvider { host, node, egress }
    }
}

impl MachineRuntimeProvider for HostedRuntimeProvider {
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
        let guest_spec = GuestSpec {
            key: guest_key(&self.node, &machine),
            disk: spec.image,
            vcpus: spec.vcpus,
            mem_mib: spec.mem_mib,
            tap: wired.as_ref().map(|wired| Tap {
                device: wired.tap.clone(),
                guest_mac: wired.guest_mac.clone(),
                boot_arg: wired.boot_arg.clone(),
            }),
        };
        // `wired` moves into the future and from there into the runtime, so
        // a failed boot removes the egress it installed.
        Box::pin(async move {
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
            Ok(Arc::new(HostedRuntime {
                guest,
                egress: Mutex::new(wired),
                agent_timeout: AGENT_TIMEOUT,
            }) as Arc<dyn MachineRuntime>)
        })
    }
}

struct HostedRuntime {
    guest: Arc<dyn MachineGuest>,
    /// Removed at kill, or with the runtime.
    egress: Mutex<Option<Wired>>,
    agent_timeout: Duration,
}

impl HostedRuntime {
    /// One exchange with the agent, within the timeout: open a channel of
    /// `kind`, send `tar` if there is one, and read the reply to its exit
    /// status. Returns the reply's data, which with its stderr may not exceed
    /// [`MAX_TAR`].
    async fn exchange(
        &self,
        kind: ChannelKind,
        tar: Option<&[u8]>,
    ) -> Result<Vec<u8>, RuntimeError> {
        let exchange = async {
            let connected = self.guest.connect(AGENT_PORT).await;
            let mut channel = connected.map_err(|e| io::Error::other(e.to_string()))?;
            vsock::send_frame(&mut channel, &kind.header()).await?;
            if let Some(tar) = tar {
                for chunk in tar.chunks(CHUNK) {
                    vsock::send_frame(&mut channel, &Frame::Data(chunk.to_vec()).encode()).await?;
                }
                vsock::send_frame(&mut channel, &Frame::Eof.encode()).await?;
            }
            let (mut data, mut stderr) = (Vec::new(), Vec::new());
            loop {
                let body = vsock::recv_frame(&mut channel, MAX_FRAME).await?;
                match Frame::decode(&body) {
                    Some(Frame::Data(bytes)) => data.extend_from_slice(&bytes),
                    Some(Frame::Stderr(bytes)) => stderr.extend_from_slice(&bytes),
                    Some(Frame::Eof) => {}
                    Some(Frame::ExitStatus(0)) => return Ok(data),
                    Some(Frame::ExitStatus(code)) => {
                        let stderr = String::from_utf8_lossy(&stderr);
                        return Err(io::Error::other(format!("status {code}: {stderr}")));
                    }
                    _ => return Err(io::Error::other("unexpected frame")),
                }
                if data.len() + stderr.len() > MAX_TAR {
                    return Err(io::Error::other(format!(
                        "over the {MAX_TAR}-byte sync cap"
                    )));
                }
            }
        };
        let timeout = self.agent_timeout;
        match tokio::time::timeout(timeout, exchange).await {
            Ok(Ok(data)) => Ok(data),
            Ok(Err(e)) => Err(RuntimeError(format!("guest agent, {kind:?}: {e}"))),
            Err(_) => Err(RuntimeError(format!(
                "guest agent, {kind:?}: did not finish within {timeout:?}"
            ))),
        }
    }
}

impl MachineRuntime for HostedRuntime {
    fn pause(&self) -> BoxFuture<'_, Result<(), RuntimeError>> {
        Box::pin(async move {
            let paused = self.guest.pause().await;
            paused.map_err(|e| RuntimeError(e.to_string()))
        })
    }

    fn resume(&self) -> BoxFuture<'_, Result<(), RuntimeError>> {
        Box::pin(async move {
            let resumed = self.guest.resume().await;
            resumed.map_err(|e| RuntimeError(e.to_string()))
        })
    }

    fn kill(&self) -> BoxFuture<'_, ()> {
        Box::pin(async move {
            self.guest.stop().await;
            drop(self.egress.lock().expect("egress").take());
        })
    }

    fn push_ws(&self, ws: PathBuf) -> BoxFuture<'_, Result<(), RuntimeError>> {
        Box::pin(async move {
            let dir = Dir::open_ambient_dir(&ws, cap_std::ambient_authority())?;
            let tar = ws_sync::tar_workspace(&dir)?;
            self.exchange(ChannelKind::WsPush, Some(&tar)).await?;
            Ok(())
        })
    }

    fn pull_ws(&self, ws: PathBuf) -> BoxFuture<'_, Result<(), RuntimeError>> {
        Box::pin(async move {
            // Flush first, so the pause that follows the pull finds a clean
            // filesystem.
            self.exchange(ChannelKind::Sync, None).await?;
            let tar = self.exchange(ChannelKind::WsPull, None).await?;
            // The directory is touched only once the whole tar has arrived.
            let restored = ws_sync::restore_workspace(&ws, &tar);
            restored.map_err(|e| RuntimeError(format!("workspace restore: {e}")))
        })
    }
}

#[cfg(test)]
mod tests {
    use tokio::io::DuplexStream;

    use super::*;

    /// A guest whose agent answers every channel with `reply`'s frames, or
    /// with nothing at all.
    struct Agent {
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
                    vsock::send_frame(&mut agent, &frame.encode())
                        .await
                        .expect("reply");
                }
                self.held.lock().unwrap().push(agent);
                Ok(Box::new(host) as Box<dyn Duplex>)
            })
        }

        fn pause(&self) -> BoxFuture<'_, Result<(), GuestError>> {
            Box::pin(async { Ok(()) })
        }

        fn resume(&self) -> BoxFuture<'_, Result<(), GuestError>> {
            Box::pin(async { Ok(()) })
        }

        fn stop(&self) -> BoxFuture<'_, ()> {
            Box::pin(async {})
        }

        fn console_tail(&self) -> BoxFuture<'_, String> {
            Box::pin(async { String::new() })
        }
    }

    /// A workspace holding one file, and a runtime whose agent answers
    /// `reply`.
    fn fixture(
        reply: Option<fn() -> Vec<Frame>>,
    ) -> (tempfile::TempDir, Arc<Agent>, HostedRuntime) {
        let ws = tempfile::tempdir().expect("tempdir");
        std::fs::write(ws.path().join("notes.txt"), b"committed").expect("seed");
        let held = Mutex::new(Vec::new());
        let agent = Arc::new(Agent { reply, held });
        let runtime = HostedRuntime {
            guest: agent.clone(),
            egress: Mutex::new(None),
            agent_timeout: match reply {
                Some(_) => AGENT_TIMEOUT,
                None => Duration::from_millis(50),
            },
        };
        (ws, agent, runtime)
    }

    /// The pull's outcome, and whether the workspace still holds its file.
    async fn pull(reply: Option<fn() -> Vec<Frame>>) -> (Result<(), RuntimeError>, bool) {
        let (ws, _agent, runtime) = fixture(reply);
        let pulled = runtime.pull_ws(ws.path().to_path_buf()).await;
        (pulled, ws.path().join("notes.txt").exists())
    }

    #[test]
    fn the_sync_caps_agree_across_the_crates() {
        assert_eq!(MAX_TAR as u64, entity::facet::MAX_TREE_BYTES);
        assert_eq!(MAX_TAR, ws_sync::MAX_TAR);
    }

    #[tokio::test]
    async fn a_push_sends_the_workspace_as_a_tar() {
        let (ws, agent, runtime) = fixture(Some(|| vec![Frame::ExitStatus(0)]));
        runtime
            .push_ws(ws.path().to_path_buf())
            .await
            .expect("push");

        let mut channel = agent.held.lock().unwrap().pop().expect("a channel");
        let header = vsock::recv_frame(&mut channel, MAX_FRAME)
            .await
            .expect("header");
        assert_eq!(
            ChannelKind::parse(&header).expect("kind"),
            ChannelKind::WsPush
        );
        let mut sent = Vec::new();
        loop {
            let body = vsock::recv_frame(&mut channel, MAX_FRAME)
                .await
                .expect("frame");
            match Frame::decode(&body) {
                Some(Frame::Data(bytes)) => sent.extend_from_slice(&bytes),
                Some(Frame::Eof) => break,
                other => panic!("unexpected {other:?}"),
            }
        }
        let dir = Dir::open_ambient_dir(ws.path(), cap_std::ambient_authority()).expect("open");
        assert_eq!(sent, ws_sync::tar_workspace(&dir).expect("tar"));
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
        let reply = || vec![Frame::Stderr(b"tmpfs full".to_vec()), Frame::ExitStatus(1)];
        let (pulled, kept) = pull(Some(reply)).await;
        assert!(pulled.expect_err("refused").0.contains("tmpfs full"));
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
