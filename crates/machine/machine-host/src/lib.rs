//! The mechanism (machine-host §3.1): what a node holds machines with.
//!
//! The **host** is the node side, the **machine** is the box (a microVM or a
//! container), its **guest** is what runs inside it, and **`machine-guest`**
//! is the process inside the guest that answers the host. A [`LiveMachine`] is one
//! live machine, a [`MachineName`] its name on the host, a [`MachineSpec`] what
//! it starts from, and a [`HostError`] the mechanism's failure.
//!
//! [`MachineHost`] is a node's mechanism, chosen by the operator and never
//! probed: [`microvm`] boots Firecracker, [`container`] drives the `docker`
//! CLI. [`boot`] starts a machine on one and waits for its `machine-guest`,
//! which its consumer then reaches over `machine_proto`.
//!
//! Two consumers boot machines: persistent machines (`machine`), and the
//! microVM grade of the agent sandbox's `Native` tier (`agent-sandbox`). The
//! tier's container grade boots none: it runs an image reference, with
//! [`ContainerHost::start_container`](container::ContainerHost::start_container).
//!
//! A machine runs over one host directory, its workspace, which its guest
//! sees at [`WORKSPACE`] (the mount, machine-host §3.3). A container shares
//! the directory. A microVM holds a copy, which [`mount`] (feature
//! `workspace`) moves through the guest as a `machine_proto::workspace_tar`.

use std::net::Ipv4Addr;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use machine_proto::GUEST_PORT;
use tokio::io::AsyncRead;
use tokio::io::AsyncWrite;

pub mod container;
pub mod microvm;
#[cfg(feature = "workspace")]
pub mod mount;

/// Where a guest sees its workspace: the home directory of every process
/// `machine-guest` starts (machine-host §2).
pub const WORKSPACE: &str = "/workspace";

/// What the two traits' methods return, so both stay object-safe.
pub type BoxFuture<'a, T> = std::pin::Pin<Box<dyn Future<Output = T> + Send + 'a>>;

/// A mechanism's grade, the confinement it gives (machine-host §2).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Grade {
    /// Hardware isolation: the microVM mechanism.
    Hardware,
    /// Shared-kernel confinement: the container mechanism, for development.
    SharedKernel,
}

impl std::fmt::Display for Grade {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Grade::Hardware => "hardware",
            Grade::SharedKernel => "shared-kernel",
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
/// Two names that differ only there are one name, so a caller whose names can
/// hold such characters makes them unique with a digest.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MachineName(String);

impl MachineName {
    /// The machine `machine` of `node`. Several nodes can share a host, where
    /// one node's cleanup must not take another's machine.
    pub fn on_node(node: &str, machine: &str) -> MachineName {
        MachineName(Self::fit(&format!("{node}-{machine}")))
    }

    /// A machine no node scopes: `machine` is already unique on its host.
    pub fn unscoped(machine: &str) -> MachineName {
        MachineName(Self::fit(machine))
    }

    fn fit(name: &str) -> String {
        let fits = |c: char| c.is_ascii_alphanumeric() || matches!(c, '.' | '_' | '-');
        name.chars()
            .map(|c| if fits(c) { c } else { '_' })
            .collect()
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

/// A machine's network (machine-host §3.1): one interface in the guest, which
/// the mechanism addresses, so the image needs no DHCP client.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Network {
    /// The interface on the host that carries the guest's traffic. The caller
    /// makes and removes it, since the caller's firewall rules name it. It is
    /// a tap, the one kind a mechanism here can attach.
    pub host_device: String,
    pub guest_mac: String,
    pub guest: Ipv4Addr,
    pub gateway: Ipv4Addr,
    /// The length of the prefix `guest` and `gateway` share.
    pub prefix: u8,
}

/// What varies per machine. The mechanism's own assets are the host's.
#[derive(Clone, Debug)]
pub struct MachineSpec {
    pub name: MachineName,
    /// The root block image. The guest reads and writes this very file.
    pub image: PathBuf,
    /// The host directory the guest sees at [`WORKSPACE`].
    pub workspace: PathBuf,
    pub vcpus: u8,
    pub memory_mib: u32,
    /// None is no network device. A host that does not support a network
    /// refuses to start a machine with one.
    pub network: Option<Network>,
}

/// A node's mechanism (machine-host §3.1).
pub trait MachineHost: Send + Sync + 'static {
    fn grade(&self) -> Grade;

    /// Whether a machine here can have a [`Network`].
    fn supports_network(&self) -> bool {
        false
    }

    /// Start a machine on `spec.image`, over `spec.workspace`. It resolves once
    /// the machine is up, not once its guest serves: [`boot`] waits for that.
    fn start(
        &self,
        spec: MachineSpec,
    ) -> BoxFuture<'static, Result<Arc<dyn LiveMachine>, HostError>>;

    /// Stop the machine named `name`, if this host holds one: a killed node
    /// leaves its machines running, and holds no [`LiveMachine`] to stop them
    /// with. It resolves once the machine is gone, and fails when it might
    /// not be.
    fn stop_by_name<'a>(&'a self, name: &'a MachineName) -> BoxFuture<'a, Result<(), HostError>>;
}

/// A machine this host started (machine-host §3.1), as the mechanism holds it.
/// Dropping it stops the machine.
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

/// How long a boot may take to answer: a full distribution's init is slow.
const READY_TIMEOUT: Duration = Duration::from_secs(60);

/// How long one probe of a booting guest may take. A guest can accept a dial
/// and never answer it, so a probe is given up and sent again.
const PROBE_TIMEOUT: Duration = Duration::from_secs(5);

/// How long a booted guest may take to answer a dial, or to take or give one
/// copy of the workspace, before its consumer gives up on it (machine-host
/// §3.2). Several times what a full copy needs over a slow channel.
pub const GUEST_TIMEOUT: Duration = Duration::from_secs(30);

/// Start a machine on `spec` and wait until its `machine-guest` answers. A
/// failed boot leaves no machine, and its error ends with the console.
pub async fn boot(
    host: &dyn MachineHost,
    spec: MachineSpec,
) -> Result<Arc<dyn LiveMachine>, HostError> {
    let live = host.start(spec).await?;
    let Err(e) = wait_ready(&*live, GUEST_PORT, READY_TIMEOUT).await else {
        return Ok(live);
    };
    // The console is the guest's own account of why: a kernel panic, a root
    // that would not mount, an image with no `machine-guest`.
    let console = live.console_tail().await;
    live.stop().await;
    let told = |e| format!("{e}; guest said: {console}");
    Err(match e {
        HostError::Gone(e) => HostError::Gone(told(e)),
        HostError::Mechanism(e) => HostError::Mechanism(told(e)),
    })
}

/// Stop the machine named `name` as [`MachineHost::stop_by_name`] does, and
/// ask again until the host confirms that it is gone, or never was there. For
/// a consumer that must not go on beside it.
pub async fn stop_until_gone(host: &dyn MachineHost, name: &MachineName) {
    until_gone(|| host.stop_by_name(name)).await;
}

/// The bound on stopping one machine a killed node left behind.
const LEFTOVER_TIMEOUT: Duration = Duration::from_secs(60);

/// Stop the machine named `name`, which an earlier process of this node may
/// have left running, for a node's start: it fails when the machine might
/// still run, a mechanism that does not answer in time included.
pub async fn stop_leftover(host: &dyn MachineHost, name: &MachineName) -> Result<(), HostError> {
    let stopped = tokio::time::timeout(LEFTOVER_TIMEOUT, host.stop_by_name(name)).await;
    stopped.unwrap_or_else(|_| {
        let late = format!("not stopped within {LEFTOVER_TIMEOUT:?}");
        Err(HostError::Mechanism(late))
    })
}

/// The first wait before a stop is tried again, doubled up to the second.
const STOP_RETRY: Duration = Duration::from_millis(100);
const STOP_RETRY_MAX: Duration = Duration::from_secs(5);

/// Repeat `stop` until it succeeds.
async fn until_gone<F>(stop: impl Fn() -> F)
where
    F: Future<Output = Result<(), HostError>>,
{
    let mut wait = STOP_RETRY;
    while stop().await.is_err() {
        tokio::time::sleep(wait).await;
        wait = (wait * 2).min(STOP_RETRY_MAX);
    }
}

/// Wait until `machine`'s guest answers on `port`, for `timeout` at most,
/// whatever the guest does. A machine that died fails at once as
/// [`HostError::Gone`]; the poll backs off from 50 ms to 1 s because a
/// container's probe spawns a process.
async fn wait_ready(
    machine: &dyn LiveMachine,
    port: u32,
    timeout: Duration,
) -> Result<(), HostError> {
    let deadline = tokio::time::Instant::now() + timeout;
    let mut poll = Duration::from_millis(50);
    loop {
        let now = tokio::time::Instant::now();
        let probe = tokio::time::timeout_at(deadline.min(now + PROBE_TIMEOUT), async {
            machine.connect(port).await.map(drop)
        });
        let last = match probe.await {
            Ok(Ok(())) => return Ok(()),
            Ok(Err(e)) => e.to_string(),
            Err(_) => "the guest did not answer the dial".to_string(),
        };
        // A mechanism that cannot say in time has not said the machine died.
        let alive = tokio::time::timeout_at(deadline, machine.alive()).await;
        if !alive.unwrap_or(true) {
            return Err(HostError::Gone(format!(
                "machine exited before its guest answered on port {port}: {last}"
            )));
        }
        if tokio::time::Instant::now() >= deadline {
            return Err(HostError::Mechanism(format!(
                "guest not serving on port {port} within {timeout:?}: {last}"
            )));
        }
        tokio::time::sleep(poll).await;
        poll = (poll * 2).min(Duration::from_secs(1));
    }
}

/// A bidirectional byte stream, whatever carries it.
pub trait Duplex: AsyncRead + AsyncWrite + Unpin + Send {}

impl<T: AsyncRead + AsyncWrite + Unpin + Send> Duplex for T {}

#[cfg(test)]
mod tests {
    use std::sync::atomic::AtomicUsize;
    use std::sync::atomic::Ordering;

    use super::*;

    /// A live machine whose guest leaves the first `silent` dials unanswered.
    struct Guest {
        silent: usize,
        dials: AtomicUsize,
    }

    impl LiveMachine for Guest {
        fn alive(&self) -> BoxFuture<'_, bool> {
            Box::pin(async { true })
        }

        fn connect(&self, _port: u32) -> BoxFuture<'_, Result<Box<dyn Duplex>, HostError>> {
            Box::pin(async {
                if self.dials.fetch_add(1, Ordering::Relaxed) < self.silent {
                    std::future::pending::<()>().await;
                }
                Ok(Box::new(tokio::io::duplex(1).0) as Box<dyn Duplex>)
            })
        }

        fn mount(&self) -> Mount {
            Mount::Shared
        }

        fn stop(&self) -> BoxFuture<'_, ()> {
            Box::pin(async {})
        }

        fn console_tail(&self) -> BoxFuture<'_, String> {
            Box::pin(async { String::new() })
        }
    }

    /// Wait `timeout` for a guest silent for its first `silent` dials. The
    /// clock is the test's, so a wait without a bound ends at the outer one.
    async fn wait(silent: usize, timeout: Duration) -> Result<(), HostError> {
        let dials = AtomicUsize::new(0);
        let guest = Guest { silent, dials };
        tokio::time::timeout(Duration::from_secs(3600), wait_ready(&guest, 62, timeout))
            .await
            .expect("the wait has a bound")
    }

    #[tokio::test(start_paused = true)]
    async fn a_silent_guest_fails_the_wait_within_its_timeout() {
        let waited = wait(usize::MAX, Duration::from_secs(60)).await;
        assert!(
            matches!(&waited, Err(HostError::Mechanism(e)) if e.contains("not serving")),
            "{waited:?}"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn a_guest_that_ignores_one_dial_is_dialed_again() {
        wait(1, Duration::from_secs(60)).await.expect("ready");
    }
}
