//! The `Native` tier in a Firecracker microVM (agent-sandbox §5.4): hardware
//! isolation, one VM per activation, booted on the first `Native` call and
//! killed on release. It builds everywhere and runs on Linux with `/dev/kvm`;
//! elsewhere provisioning fails the call as a `ToolError`.
//!
//! # The workspace travels as a tar stream
//!
//! Firecracker shares no filesystem with its host, so the workspace is
//! mounted as a copy (machine-host §3.3) and every call is a bracket:
//!
//! 1. **push**: the workspace is packed through its capability handle (S1) and
//!    replaces the guest's `/workspace`;
//! 2. **exec**: `/bin/sh -c <command>` runs in `/workspace`, its home directory;
//! 3. **pull**: the guest's `/workspace` comes back and replaces the
//!    workspace's contents.
//!
//! The guest's other state lasts for the activation. What a background
//! process writes after its command returns is pulled by a later call. Both
//! directions are capped at [`machine_proto::MAX_TAR_BYTES`]. Files, directories,
//! relative symlinks, and the executable bit make the round trip; absolute
//! symlinks, hard links, device and fifo nodes, and the `suid`, `sgid`, and
//! sticky bits do not (`machine_proto::workspace_tar`).
//!
//! # The guest
//!
//! The guest is a machine like any other (machine-host §3.2): the image's
//! init starts `guest/machine-guest`, and each step of the bracket is one
//! channel of [`machine_proto`]. A push or a pull `machine-guest` refuses fails
//! the call, and the VM is kept. A transport failure (a refused connection, a
//! short read, a frame over its cap) is single-tier loss (agent-sandbox §6): the VM
//! is killed and forgotten, the call fails, and the next call boots another
//! under the acquisition already journaled.
//!
//! As in a container, the runtime's timeout bounds the outcome, not the
//! effect: the guest's process runs on until release.
//!
//! # The other tiers wait out a call
//!
//! The workspace is mounted as a copy (machine-host §3.3), and the pull
//! replaces the directory with what the guest holds. A file the host wrote
//! between the push and the pull would be erased after its call succeeded.
//! So a call holds the tier's lock from before its push until after its pull,
//! and a `Workspace` or `Compute` call holds it shared: a file tool waits
//! behind a running command, and the runtime's timeout counts the wait. A
//! container shares the directory and takes no lock.
//!
//! # A capture waits out a pull
//!
//! The runtime captures the directory after every call, and one call's
//! capture can come due while another's bracket runs. Reading between the
//! push and the pull is sound; reading while the pull moves the old entries
//! out and the new ones in is not (machine-host §3.3). So the pull's restore
//! and the capture ([`Sandbox::capture`](agent::Sandbox::capture)) take one
//! mutex, both synchronously: a capture waits for one restore at most.

use std::path::Path;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering;
use std::time::Duration;

use agent::ToolError;
use cap_std::fs::Dir;
use machine_host::microvm;
use machine_host::microvm::MicroVm;
use machine_host::mount;
use machine_proto::GUEST_PORT;
use machine_proto::aio;
use machine_proto::aio::ExchangeError;
use machine_proto::workspace_tar;
use serde_json::Value;
use serde_json::json;

use crate::microvm::roots::RootPool;
use crate::native::capped;

mod roots;

/// Names this tier's control directories apart from the machine's.
const NAME_PREFIX: &str = "agent-sandbox";

/// How long a boot may take until `machine-guest` listens, and how often
/// it is dialed. The image's own init starts `machine-guest`, and a
/// distribution's init is slow.
const GUEST_READY_TIMEOUT: Duration = Duration::from_secs(60);
const GUEST_READY_POLL: Duration = Duration::from_millis(100);

/// What the host keeps of each output stream, well past what a result
/// reports ([`capped`]).
const KEPT_BYTES: usize = 256 * 1024;

const VCPUS: u32 = 1;
/// The guest's memory, and so its weight against the node's admission bound
/// (agent-sandbox §4.3). The VMM's own few MiB ride inside the rounding.
pub(crate) const MEMORY_MIB: u32 = 256;

/// The image's own init, over the root drive, as a persistent machine boots.
/// `quiet`, because the serial console is emulated and kernel messages slow
/// the boot; a panic still prints.
const BOOT_ARGS: &str = "console=ttyS0 reboot=k panic=1 pci=off quiet root=/dev/vda rw";

/// A node's Firecracker assets, for
/// [`TieredSandboxes::microvm`](crate::TieredSandboxes::microvm).
/// The base image is not among them: it is the sandbox config's `image`, a host path
/// to an ext4 machine image (machine-host §3.2), so that the kind digest
/// covers it (agent §6.2).
pub struct MicroVmConfig {
    binary: PathBuf,
    kernel: PathBuf,
    roots: Option<Arc<RootPool>>,
}

impl MicroVmConfig {
    /// `binary` is the `firecracker` executable, `kernel` an uncompressed
    /// kernel image.
    pub fn new(binary: impl Into<PathBuf>, kernel: impl Into<PathBuf>) -> MicroVmConfig {
        MicroVmConfig {
            binary: binary.into(),
            kernel: kernel.into(),
            roots: None,
        }
    }

    /// Keep `depth` copies of each base image ready in `dir`, a directory
    /// this provider alone uses (`roots`), so that a provision claims one
    /// instead of copying. [`TieredSandboxes::warm`](crate::TieredSandboxes::warm)
    /// fills it at a node's start, and each claim refills it. The copies cost
    /// `depth` images of disk, nothing where the filesystem reflinks.
    pub fn warm_roots(mut self, dir: impl Into<PathBuf>, depth: usize) -> MicroVmConfig {
        self.roots = (depth > 0).then(|| Arc::new(RootPool::new(dir.into(), depth)));
        self
    }

    /// Fill the pool of roots for `base`, after dropping what an earlier
    /// process left in it.
    pub(crate) async fn warm(&self, base: PathBuf) -> Result<(), String> {
        let Some(pool) = self.roots.clone() else {
            return Ok(());
        };
        let filled = tokio::task::spawn_blocking(move || {
            pool.reset()?;
            pool.fill(&base)
        });
        match filled.await {
            Ok(filled) => filled.map_err(|e| format!("microVM roots: {e}")),
            Err(e) => Err(format!("microVM roots: {e}")),
        }
    }

    /// One root drive, vsock, and no network device (agent-sandbox §1.1).
    fn boot_config(&self, root: &Path) -> microvm::BootConfig {
        let mut vm = microvm::BootConfig::new(&self.binary, &self.kernel, BOOT_ARGS, root);
        vm.vcpus = VCPUS;
        vm.memory_mib = MEMORY_MIB;
        vm
    }
}

pub(crate) struct NativeMicroVm {
    config: Arc<MicroVmConfig>,
    /// The sandbox config's image: the path of the base image.
    image: String,
    /// Packs the workspace (S1).
    dir: Arc<Dir>,
    /// Where the pull is restored.
    workspace: PathBuf,
    /// Names the VM's control directory: a digest of the workspace path,
    /// which no two agents share.
    control_name: String,
    /// `tokio`'s mutex, held for the whole call: provisioning awaits under
    /// it, and two brackets on one VM must not interleave.
    vm: tokio::sync::Mutex<Option<Booted>>,
    /// Held exclusively from a call's push to its pull, and shared by the
    /// other tiers' calls (module docs). Taken after `vm`, never before, so
    /// a boot delays no file tool.
    copy: tokio::sync::RwLock<()>,
    /// Held by a pull's restore and by the runtime's capture (module docs).
    restoring: std::sync::Mutex<()>,
    /// Set before the first boot. While unset, release touches no `tokio`
    /// runtime.
    attempted: AtomicBool,
    /// As the container's (`crate::container`): its `teardown` is set by an
    /// eviction, and cleared under `vm` by whoever then kills the VM.
    evicted: Arc<crate::Evicted>,
}

impl NativeMicroVm {
    pub(crate) fn new(
        config: Arc<MicroVmConfig>,
        image: String,
        dir: Arc<Dir>,
        workspace: &Path,
        evicted: Arc<crate::Evicted>,
    ) -> NativeMicroVm {
        let digest = crate::fnv64(workspace.display().to_string().as_bytes());
        NativeMicroVm {
            config,
            image,
            dir,
            workspace: workspace.to_path_buf(),
            control_name: format!("{digest:016x}"),
            vm: tokio::sync::Mutex::new(None),
            copy: tokio::sync::RwLock::new(()),
            restoring: std::sync::Mutex::new(()),
            attempted: AtomicBool::new(false),
            evicted,
        }
    }

    /// What a `Workspace` or `Compute` call holds while it reads or writes
    /// the directory: no pull replaces it meanwhile.
    pub(crate) async fn hold_workspace(&self) -> tokio::sync::RwLockReadGuard<'_, ()> {
        self.copy.read().await
    }

    /// Run `read`, a capture of the directory, while no pull replaces it.
    pub(crate) fn capture(&self, read: &mut dyn FnMut()) {
        let _whole = hold(&self.restoring);
        read()
    }

    pub(crate) async fn run(&self, command: &str) -> Result<Value, ToolError> {
        let mut slot = self.vm.lock().await;
        self.remove_evicted(&mut slot).await;
        // A VM that exited is single-tier loss now, not a connect timeout
        // later.
        if slot.as_mut().is_some_and(Booted::exited) {
            stop(&mut slot).await;
        }
        let vsock = match &*slot {
            Some(booted) => booted.vsock.clone(),
            None => slot.insert(self.provision().await?).vsock.clone(),
        };
        let outcome = {
            let _copied = self.copy.write().await;
            bracket(&self.dir, &self.workspace, &self.restoring, &vsock, command).await
        };
        match outcome {
            Ok(outcome) => Ok(outcome),
            Err(e @ ExchangeError::Refused(_)) => Err(ToolError::Sandbox(format!("native: {e}"))),
            Err(e @ ExchangeError::Transport(_)) => {
                stop(&mut slot).await;
                Err(ToolError::Sandbox(format!("native: {e}")))
            }
        }
    }

    async fn provision(&self) -> Result<Booted, ToolError> {
        self.attempted.store(true, Ordering::SeqCst);
        let fail = |e: String| ToolError::Sandbox(format!("native: provision: {e}"));
        let control = microvm::control_dir(NAME_PREFIX, &self.control_name)
            .await
            .map_err(|e| fail(e.to_string()))?;
        // A private copy: the guest writes to its root, and the base serves
        // every later activation. A ready one from the pool if it has one,
        // which a refill then replaces (`roots`).
        let mut booted = Booted {
            vsock: PathBuf::new(),
            vmm: None,
            claimed: self
                .claim()
                .map_err(|e| fail(format!("root from the pool: {e}")))?,
        };
        let root = match &booted.claimed {
            Some(root) => root.clone(),
            None => {
                let (base, root) = (PathBuf::from(&self.image), control.join("root.ext4"));
                let (from, to) = (base.clone(), root.clone());
                let copied = tokio::task::spawn_blocking(move || roots::clone_or_copy(&from, &to))
                    .await
                    .unwrap_or_else(|e| Err(std::io::Error::other(e)));
                copied
                    .map_err(|e| fail(format!("root from base image {}: {e}", base.display())))?;
                root
            }
        };
        // From here the VM's `stop` also removes a claimed root.
        let vm = match MicroVm::start(&self.config.boot_config(&root), &control).await {
            Ok(vm) => vm,
            Err(e) => {
                stop(&mut Some(booted)).await;
                return Err(fail(e.to_string()));
            }
        };
        booted.vsock = vm.vsock_path();
        let vsock = booted.vsock.clone();
        let vm = booted.vmm.insert(vm);
        let ready = vm
            .wait_ready(GUEST_READY_TIMEOUT, GUEST_READY_POLL, || {
                let vsock = vsock.clone();
                // The muxer answers the dial only once `machine-guest` listens.
                async move { microvm::connect(&vsock, GUEST_PORT).await.is_ok() }
            })
            .await;
        if let Err(e) = ready {
            stop(&mut Some(booted)).await;
            return Err(fail(e.to_string()));
        }
        Ok(booted)
    }

    /// A ready root from the pool, if one is configured and holds one, and a
    /// refill behind it either way.
    fn claim(&self) -> std::io::Result<Option<PathBuf>> {
        let Some(pool) = &self.config.roots else {
            return Ok(None);
        };
        let base = PathBuf::from(&self.image);
        let claimed = pool.take(&base, &self.control_name);
        let pool = Arc::clone(pool);
        tokio::task::spawn_blocking(move || pool.fill(&base));
        claimed
    }

    /// Kill the VM if it is still marked evicted.
    pub(crate) async fn teardown_evicted(&self) {
        let mut slot = self.vm.lock().await;
        self.remove_evicted(&mut slot).await;
    }

    /// The control directory goes too: its root is a whole image's copy.
    async fn remove_evicted(&self, slot: &mut Option<Booted>) {
        if self.evicted.teardown.swap(false, Ordering::SeqCst) {
            stop(slot).await;
            let control = microvm::control_path(NAME_PREFIX, &self.control_name);
            let _ = tokio::fs::remove_dir_all(control).await;
        }
    }

    /// Kills the VM and removes its control directory (S5). Idempotent.
    pub(crate) async fn release(&self) {
        if !self.attempted.load(Ordering::SeqCst) {
            return;
        }
        stop(&mut *self.vm.lock().await).await;
        let control = microvm::control_path(NAME_PREFIX, &self.control_name);
        let _ = tokio::fs::remove_dir_all(control).await;
    }
}

/// A booted machine.
struct Booted {
    /// Where its `machine-guest` answers.
    vsock: PathBuf,
    /// The VMM behind it. A test attaches a fake guest's socket with none.
    vmm: Option<MicroVm>,
    /// Its root, when the pool provided it: outside the control directory,
    /// so removed with the VM.
    claimed: Option<PathBuf>,
}

impl Booted {
    fn exited(&mut self) -> bool {
        let vmm = self.vmm.as_mut();
        vmm.is_some_and(|vm| vm.try_exited().is_some())
    }
}

async fn stop(slot: &mut Option<Booted>) {
    let Some(booted) = slot.take() else {
        return;
    };
    if let Some(mut vm) = booted.vmm {
        vm.stop().await;
    }
    if let Some(root) = booted.claimed {
        let _ = tokio::fs::remove_file(root).await;
    }
}

/// One call's push, exec, and pull, a channel each. Only a
/// [`ExchangeError::Transport`] is single-tier loss.
async fn bracket(
    dir: &Dir,
    workspace: &Path,
    restoring: &std::sync::Mutex<()>,
    vsock: &Path,
    command: &str,
) -> Result<Value, ExchangeError> {
    let transport = |what: &str, e: std::io::Error| {
        ExchangeError::Transport(std::io::Error::other(format!("{what}: {e}")))
    };
    let tar = workspace_tar::pack(dir).map_err(|e| transport("pack", e))?;
    let channel = || microvm::connect(vsock, GUEST_PORT);
    aio::workspace_push(channel().await?, &tar).await?;
    let argv = ["/bin/sh", "-c", command].map(String::from).to_vec();
    let output = aio::exec(channel().await?, argv, KEPT_BYTES).await?;
    let tar = aio::workspace_pull(channel().await?).await?;
    // Staged: the workspace is captured after every call, so a truncated tar
    // must leave it untouched, never half replaced. And no capture reads it
    // while the staged tree moves in.
    {
        let _alone = hold(restoring);
        mount::restore(workspace, &tar).map_err(|e| transport("unpack", e))?;
    }
    // A nonzero exit is an outcome for the model, not an error.
    Ok(json!({
        "exit_code": output.status,
        "stdout": capped(&output.stdout),
        "stderr": capped(&output.stderr),
    }))
}

/// The lock guards no data, so a holder that panicked left nothing broken.
fn hold(restoring: &std::sync::Mutex<()>) -> std::sync::MutexGuard<'_, ()> {
    restoring
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}

#[cfg(test)]
mod tests;
