//! The mechanism (machine-host §3.1): what a node holds machines with.
//!
//! The **host** is the node side, the **machine** is the box (a microVM or a
//! container), its **guest** is what runs inside it, and the **agent** is the
//! process inside the guest that answers a protocol. A [`LiveMachine`] is one
//! live machine, a [`MachineKey`] its name on the host, a [`MachineSpec`] what
//! it starts from, and a [`HostError`] the mechanism's failure.
//!
//! Two consumers hold machines: persistent machines (`machine`), through
//! [`MachineHost`], and the agent sandbox's `Native` tier (`agent-sandbox`),
//! which drives [`container`] and [`microvm`] itself. A persistent machine's
//! agent and the sandbox's microVM agent each speak their own protocol;
//! `machine_proto` defines both.
//!
//! [`MachineHost`] is a node's mechanism, chosen by the operator and never
//! probed: [`microvm`] boots Firecracker, [`container`] drives the `docker`
//! CLI. [`vsock`] dials a microVM's listener.
//!
//! A machine runs over one host directory, its workspace, which its guest
//! sees at [`WORKSPACE`] (the mount, machine-host §3.3). A container shares
//! the directory. A microVM holds a copy, which [`mount`] moves through the
//! guest agent; [`ws_sync`] is the tar codec both consumers copy with. Both
//! modules are behind the feature `ws`.

use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use tokio::io::AsyncRead;
use tokio::io::AsyncWrite;

pub mod container;
pub mod microvm;
#[cfg(feature = "ws")]
pub mod mount;
pub mod vsock;
#[cfg(feature = "ws")]
pub mod ws_sync;

/// Where a guest sees its workspace: the home directory of every process its
/// guest agent starts (machine-host §2).
pub const WORKSPACE: &str = "/workspace";

/// What the two traits' methods return, so both stay object-safe.
pub type BoxFuture<'a, T> = std::pin::Pin<Box<dyn Future<Output = T> + Send + 'a>>;

/// The isolation grade a mechanism gives (machine-host §2).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum MachineIsolation {
    /// Hardware virtualization.
    MicroVm,
    /// A shared kernel: a development mechanism.
    Container,
}

impl std::fmt::Display for MachineIsolation {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            MachineIsolation::MicroVm => "microvm",
            MachineIsolation::Container => "container",
        })
    }
}

/// How a machine holds its workspace (machine-host §3.3).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Mount {
    /// The guest sees the host's directory itself: a write on either side is
    /// the other's at once.
    Shared,
    /// The guest sees a copy, which [`mount::push`] and [`mount::pull`] move.
    /// A pull replaces the directory, so the host writes nothing there
    /// between a push and the pull that follows.
    Copied,
}

/// A mechanism failure, split by what the caller does next.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum HostError {
    /// The machine is absent: the caller provisions again.
    Gone(String),
    /// The mechanism failed, and the machine may still be live.
    Mechanism(String),
}

impl std::fmt::Display for HostError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            HostError::Gone(e) => write!(f, "machine gone: {e}"),
            HostError::Mechanism(e) => write!(f, "mechanism: {e}"),
        }
    }
}

/// A machine's name on its host, fit for a path and a container name: any
/// character but an ASCII letter, a digit, `.`, `_`, or `-` is written `_`.
/// Two names that differ only there are one key, so a caller whose names can
/// hold such characters makes them unique with a digest.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MachineKey(String);

impl MachineKey {
    /// The machine `machine` of `node`. Several nodes can share a host, where
    /// one node's sweep must not take another's machine.
    pub fn on_node(node: &str, machine: &str) -> MachineKey {
        MachineKey(Self::fit(&format!("{node}-{machine}")))
    }

    /// A machine no node scopes: `machine` is already unique on its host.
    pub fn unscoped(machine: &str) -> MachineKey {
        MachineKey(Self::fit(machine))
    }

    fn fit(name: &str) -> String {
        let fits = |c: char| c.is_ascii_alphanumeric() || matches!(c, '.' | '_' | '-');
        name.chars()
            .map(|c| if fits(c) { c } else { '_' })
            .collect()
    }

    pub(crate) fn slug(&self) -> &str {
        &self.0
    }
}

/// A host tap for the machine's one network device (machine §5.2).
#[derive(Clone, Debug)]
pub struct Tap {
    /// The tap's interface name on the host.
    pub device: String,
    pub guest_mac: String,
    /// The kernel `ip=` argument that addresses the guest's side, so the image
    /// needs no DHCP client.
    pub boot_arg: String,
}

/// What varies per machine. The mechanism's own assets are the host's.
#[derive(Clone, Debug)]
pub struct MachineSpec {
    pub key: MachineKey,
    /// The root block image. The guest reads and writes this very file.
    pub disk: PathBuf,
    /// The host directory the guest sees at [`WORKSPACE`].
    pub workspace: PathBuf,
    pub vcpus: u8,
    pub mem_mib: u32,
    pub tap: Option<Tap>,
}

/// A node's mechanism (machine-host §3.1).
pub trait MachineHost: Send + Sync + 'static {
    fn isolation(&self) -> MachineIsolation;

    /// Whether a machine here can take a [`Tap`].
    fn accepts_tap(&self) -> bool {
        false
    }

    /// Start a machine on `spec.disk`, over `spec.workspace`. It resolves once
    /// the machine is up, not once its agent serves: [`wait_ready`] waits for
    /// that.
    fn start(
        &self,
        spec: MachineSpec,
    ) -> BoxFuture<'static, Result<Arc<dyn LiveMachine>, HostError>>;

    /// A stream to listener `port` of the machine named `key`, or
    /// [`HostError::Gone`] when this node holds no such machine.
    fn connect_by_key<'a>(
        &'a self,
        key: &'a MachineKey,
        port: u32,
    ) -> BoxFuture<'a, Result<Box<dyn Duplex>, HostError>>;
}

/// One live machine (machine-host §3.1). Dropping it stops the machine.
pub trait LiveMachine: Send + Sync + 'static {
    fn alive(&self) -> BoxFuture<'_, bool>;

    /// A stream to listener `port` inside the guest, past the dial
    /// ([`machine_proto::aio::dial`]) under either mechanism.
    fn connect(&self, port: u32) -> BoxFuture<'_, Result<Box<dyn Duplex>, HostError>>;

    /// How this machine holds its workspace.
    fn mount(&self) -> Mount;

    /// Idempotent.
    fn stop(&self) -> BoxFuture<'_, ()>;

    /// The guest's last output, for a boot that failed inside it; empty when
    /// there is none.
    fn console_tail(&self) -> BoxFuture<'_, String>;
}

/// Wait until `machine`'s agent answers on `port`. A machine that died fails at
/// once as [`HostError::Gone`]; the poll backs off from 50 ms to 1 s because
/// a container's probe spawns a process.
pub async fn wait_ready(
    machine: &dyn LiveMachine,
    port: u32,
    timeout: Duration,
) -> Result<(), HostError> {
    let deadline = tokio::time::Instant::now() + timeout;
    let mut poll = Duration::from_millis(50);
    loop {
        let Err(last) = machine.connect(port).await else {
            return Ok(());
        };
        if !machine.alive().await {
            return Err(HostError::Gone(format!(
                "machine exited before its agent answered on port {port}: {last}"
            )));
        }
        if tokio::time::Instant::now() >= deadline {
            return Err(HostError::Mechanism(format!(
                "agent not serving on port {port} within {timeout:?}: {last}"
            )));
        }
        tokio::time::sleep(poll).await;
        poll = (poll * 2).min(Duration::from_secs(1));
    }
}

/// A bidirectional byte stream, whatever carries it.
pub trait Duplex: AsyncRead + AsyncWrite + Unpin + Send {}

impl<T: AsyncRead + AsyncWrite + Unpin + Send> Duplex for T {}
