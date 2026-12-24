//! The `Native` tier in a Firecracker microVM (agent-sandbox §5.4): hardware
//! isolation, one VM per activation, booted on the first `Native` call and
//! stopped on release. The machine host starts, reaches, and stops the VM
//! (machine-host §3.1); this module holds what a call does with it. It builds
//! everywhere and runs on Linux with `/dev/kvm`; elsewhere provisioning fails
//! the call as a `ToolError`.
//!
//! # The workspace travels as a tar stream
//!
//! Firecracker shares no filesystem with its host, so the workspace is
//! mounted as a copy (machine-host §3.3) and every call is a bracket:
//!
//! 1. **push**: the workspace is packed through its capability handle (S1) and
//!    replaces the guest's `/workspace`, unless it is still as the last bracket
//!    left it;
//! 2. **exec**: `/bin/sh -c <command>` runs in `/workspace`, its home directory;
//! 3. **pull**: the guest's `/workspace` comes back and replaces the
//!    workspace's contents.
//!
//! The guest's other state lasts for the activation. What a command writes
//! after its outcome, in the background or past its timeout, is pulled by the
//! next call, because that call pushes nothing: the guest already holds all
//! the host has. Only when a file tool or a script changed the workspace
//! meanwhile does the push replace the guest's copy, late writes included. The
//! host tells the two apart by a digest of the packed tree
//! ([`Booted::synced`]).
//!
//! Both directions are capped at [`machine_proto::MAX_TAR_BYTES`]. Files,
//! directories, relative symlinks, and the executable bit make the round trip;
//! absolute symlinks, hard links, device and fifo nodes, and the `suid`,
//! `sgid`, and sticky bits do not (`machine_proto::workspace_tar`).
//!
//! # The guest
//!
//! The guest is a machine like any other (machine-host §3.2): the image's
//! init starts `guest/machine-guest`, and each step of the bracket is one
//! channel of [`machine_proto`]. A push or a pull `machine-guest` refuses, and a
//! tree the host cannot pack or restore, fail the call, and the VM is kept. A
//! transport failure (a refused connection, a short read, a frame over its cap)
//! is single-tier loss (agent-sandbox §6): the VM is stopped and forgotten, the
//! call fails, and the next call boots another under the acquisition already
//! journaled. So is a VM found dead when a call starts: that call fails and
//! runs nothing, since its command may count on what the VM held.
//!
//! As in a container, the runtime's timeout bounds the outcome, not the
//! effect: the guest's process runs on until release.
//!
//! # A call holds the files
//!
//! The pull replaces the directory with what the guest holds, so a file the
//! host wrote between the push and the pull would be erased after its call
//! succeeded, and a capture that read half a pull would commit it. So a bracket
//! holds the agent's files ([`Files::hold`]) from before its push until after
//! its pull, and the pull's restore is one [`HeldFiles::replace`], which the
//! runtime's capture waits out.

use std::io;
use std::path::Path;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering;

use agent::Files;
use agent::HeldFiles;
use agent::ToolError;
use machine_host::GUEST_TIMEOUT;
use machine_host::LiveMachine;
use machine_host::MachineHost;
use machine_host::MachineName;
use machine_host::MachineSpec;
use machine_host::microvm::MicroVmHost;
use machine_host::mount;
use machine_proto::GUEST_PORT;
use machine_proto::aio;
use machine_proto::aio::ExchangeError;
use machine_proto::workspace_tar;
use serde_json::Value;
use serde_json::json;

use crate::microvm::roots::RootPool;
use crate::native::KEPT_BYTES;
use crate::native::capped;
use crate::native::stop_leftovers;

mod roots;

/// Names this tier's machines apart from the persistent ones.
const NAME_PREFIX: &str = "agent-sandbox";

const VCPUS: u8 = 1;
/// The guest's memory, and so its weight against the node's admission bound
/// (agent-sandbox §4.3). The VMM's own few MiB ride inside the rounding.
pub(crate) const MEMORY_MIB: u32 = 256;

/// A node's microVM mechanism, for
/// [`TieredSandboxes::microvm`](crate::TieredSandboxes::microvm).
/// The base image is not a part of it: it is the sandbox config's `image`, a host path
/// to an ext4 machine image (machine-host §3.2), so that the kind digest
/// covers it (agent §6.2).
pub struct MicroVmConfig {
    host: Arc<dyn MachineHost>,
    roots: RootPool,
    /// Holds the root of each VM that can be up, named for the VM
    /// ([`stop_leftovers`]). Beside the pool, on its filesystem.
    live: PathBuf,
    /// The leftovers were stopped and their files dropped.
    swept: tokio::sync::OnceCell<()>,
}

impl MicroVmConfig {
    /// `binary` is the `firecracker` executable, `kernel` an uncompressed
    /// kernel image, and `roots` a directory of this node's own, kept across
    /// its restarts, that holds each VM's root drive, a copy of its base image:
    /// those ready to claim under `ready/` (`roots`), and those of the VMs that
    /// are up under `live/`.
    pub fn new(
        binary: impl Into<PathBuf>,
        kernel: impl Into<PathBuf>,
        roots: impl Into<PathBuf>,
    ) -> MicroVmConfig {
        let dir = roots.into();
        MicroVmConfig {
            host: Arc::new(MicroVmHost::new(binary, kernel, NAME_PREFIX)),
            roots: RootPool::new(dir.join("ready"), 0),
            live: dir.join("live"),
            swept: tokio::sync::OnceCell::new(),
        }
    }

    /// Keep `depth` copies of each base image ready, so that a provision
    /// claims one instead of copying.
    /// [`TieredSandboxes::warm`](crate::TieredSandboxes::warm)
    /// fills the pool at a node's start, and each claim refills it. The copies
    /// cost `depth` images of disk, nothing where the filesystem reflinks.
    pub fn warm_roots(mut self, depth: usize) -> MicroVmConfig {
        self.roots.depth = depth;
        self
    }

    /// Stop the leftovers, and fill the pool of roots for `base`.
    pub(crate) async fn warm(self: Arc<Self>, base: PathBuf) -> Result<(), String> {
        self.sweep().await?;
        let filled = blocking(move || self.roots.fill(&base));
        filled.await.map_err(|e| format!("microVM roots: {e}"))
    }

    /// Stop the VMs an earlier process left, with their roots, and drop its
    /// partial copies, once, before this process makes any.
    async fn sweep(self: &Arc<Self>) -> Result<(), String> {
        let sweep = async || {
            stop_leftovers(&*self.host, &self.live).await?;
            let config = Arc::clone(self);
            let reset = blocking(move || config.roots.reset()).await;
            reset.map_err(|e| format!("microVM roots: {e}"))
        };
        self.swept.get_or_try_init(sweep).await.map(drop)
    }

    /// A root for the VM named `vm`, a private copy of `base`: a ready one if
    /// the pool has one, which a refill then replaces. Dropped part-way, it
    /// leaves at most a ready copy more.
    async fn claim_root(self: &Arc<Self>, base: &Path, vm: &MachineName) -> io::Result<PathBuf> {
        std::fs::create_dir_all(&self.live)?;
        let root = self.root(vm);
        while !self.roots.take(base, &root)? {
            let (config, base) = (Arc::clone(self), base.to_path_buf());
            blocking(move || config.roots.add(&base)).await?;
        }
        let (config, base) = (Arc::clone(self), base.to_path_buf());
        tokio::task::spawn_blocking(move || config.roots.fill(&base));
        Ok(root)
    }

    /// Where the root of the VM named `vm` is, while it has one.
    fn root(&self, vm: &MachineName) -> PathBuf {
        self.live.join(vm.as_str())
    }
}

/// `work` off the async threads: an image is large.
async fn blocking(work: impl FnOnce() -> io::Result<()> + Send + 'static) -> io::Result<()> {
    tokio::task::spawn_blocking(work).await?
}

pub(crate) struct NativeMicroVm {
    config: Arc<MicroVmConfig>,
    /// The sandbox config's image: the path of the base image.
    image: String,
    /// Held from a call's push to its pull (module docs). Taken after `vm`,
    /// never before, so a boot delays no file tool.
    files: Arc<Files>,
    /// The VM's name on the host: a digest of the workspace path, which no
    /// two agents share.
    name: MachineName,
    /// `tokio`'s mutex, held for the whole call: provisioning awaits under
    /// it, and two brackets on one VM must not interleave.
    vm: tokio::sync::Mutex<Option<Booted>>,
    /// Set before the first boot. While unset, release touches no `tokio`
    /// runtime.
    attempted: AtomicBool,
    /// A VM was lost and no call has said so yet. Set before the VM is removed,
    /// so that a call dropped meanwhile leaves the report to the next.
    lost: AtomicBool,
    /// As the container's (`crate::container`): its `teardown` is set by an
    /// eviction, and cleared under `vm` by whoever then kills the VM.
    evicted: Arc<crate::Evicted>,
}

impl NativeMicroVm {
    pub(crate) fn new(
        config: Arc<MicroVmConfig>,
        image: String,
        files: Arc<Files>,
        evicted: Arc<crate::Evicted>,
    ) -> NativeMicroVm {
        let digest = crate::fnv64(files.path().display().to_string().as_bytes());
        NativeMicroVm {
            config,
            image,
            files,
            name: MachineName::unscoped(&format!("{digest:016x}")),
            vm: tokio::sync::Mutex::new(None),
            attempted: AtomicBool::new(false),
            lost: AtomicBool::new(false),
            evicted,
        }
    }

    pub(crate) async fn run(&self, command: &str) -> Result<Value, ToolError> {
        let mut slot = self.vm.lock().await;
        self.remove_evicted(&mut slot).await;
        // A VM that exited is single-tier loss now, not a connect timeout
        // later.
        if let Some(booted) = &*slot
            && !booted.machine.alive().await
        {
            self.lose(&mut slot).await;
        }
        if self.lost.load(Ordering::SeqCst) {
            self.reported();
            return Err(ToolError::Sandbox(format!(
                "native: this command did not run: {LOST}"
            )));
        }
        let booted = match &mut *slot {
            Some(booted) => booted,
            empty => match self.provision().await {
                Ok(booted) => {
                    self.evicted.holds_state.store(true, Ordering::SeqCst);
                    empty.insert(booted)
                }
                Err(e) => {
                    self.remove(empty).await;
                    return Err(e);
                }
            },
        };
        let outcome = bracket(&self.files.hold().await, booted, command).await;
        match outcome {
            Ok(outcome) => Ok(outcome),
            Err(Fault::Kept(why)) => Err(ToolError::Sandbox(format!("native: {why}"))),
            Err(Fault::Lost(e)) => {
                self.lose(&mut slot).await;
                self.reported();
                Err(ToolError::Sandbox(format!("native: {e}: {LOST}")))
            }
        }
    }

    /// Remove a VM that was lost, and owe the report.
    async fn lose(&self, slot: &mut Option<Booted>) {
        self.lost.store(true, Ordering::SeqCst);
        self.remove(slot).await;
    }

    /// The call under way answers with the loss.
    fn reported(&self) {
        self.lost.store(false, Ordering::SeqCst);
        self.evicted.holds_state.store(false, Ordering::SeqCst);
    }

    /// Boot a VM over a root of its own, which has no network device
    /// (agent-sandbox §1.1). A boot that fails, or is dropped, leaves files
    /// that [`remove`](NativeMicroVm::remove) deletes.
    async fn provision(&self) -> Result<Booted, ToolError> {
        self.attempted.store(true, Ordering::SeqCst);
        let fail = |e: String| ToolError::Sandbox(format!("native: provision: {e}"));
        self.config.sweep().await.map_err(fail)?;
        let image = Path::new(&self.image);
        let claimed = self.config.claim_root(image, &self.name).await;
        let root =
            claimed.map_err(|e| fail(format!("root from base image {}: {e}", image.display())))?;
        let spec = MachineSpec {
            name: self.name.clone(),
            image: root,
            workspace: self.files.path().to_path_buf(),
            vcpus: VCPUS,
            memory_mib: MEMORY_MIB,
            network: None,
        };
        let booted = machine_host::boot(&*self.config.host, spec).await;
        Ok(Booted {
            machine: booted.map_err(|e| fail(e.to_string()))?,
            synced: None,
        })
    }

    /// Stop the VM if it is still marked evicted.
    pub(crate) async fn teardown_evicted(&self) {
        let mut slot = self.vm.lock().await;
        self.remove_evicted(&mut slot).await;
    }

    async fn remove_evicted(&self, slot: &mut Option<Booted>) {
        if self.evicted.teardown.load(Ordering::SeqCst) {
            // The eviction's report stands for this one too.
            self.lost.store(false, Ordering::SeqCst);
            self.remove(slot).await;
            self.evicted.teardown.store(false, Ordering::SeqCst);
        }
    }

    /// Stop the VM, then delete its root, a whole image's copy. Both go by
    /// name and not by `slot`, which a boot dropped part-way never filled.
    async fn remove(&self, slot: &mut Option<Booted>) {
        if let Some(booted) = slot.take() {
            booted.machine.stop().await;
        }
        machine_host::stop_until_gone(&*self.config.host, &self.name).await;
        let _ = tokio::fs::remove_file(self.config.root(&self.name)).await;
    }

    /// Resolves once the VM is gone, with its files (S5). Idempotent.
    pub(crate) async fn release(&self) {
        if !self.attempted.load(Ordering::SeqCst) {
            return;
        }
        self.remove(&mut *self.vm.lock().await).await;
    }
}

/// A booted machine.
struct Booted {
    machine: Arc<dyn LiveMachine>,
    /// The digest of the host's packed workspace when the guest last held all
    /// of it: after a push, and after a pull. While the host's still has it,
    /// the guest's copy is the newer one. `None` when that is not known.
    synced: Option<u64>,
}

/// What a call answers once its VM is lost (agent-sandbox §6).
const LOST: &str = "the microVM is gone, with its processes and its files outside the \
                    workspace; the next call starts a fresh one";

/// Why a bracket failed, and so whether its VM lives on.
#[derive(Debug)]
enum Fault {
    /// The guest refused a copy, or the host could not make one. The guest and
    /// the host are each as they were before it.
    Kept(String),
    /// The guest did not answer as the protocol has it: single-tier loss.
    Lost(String),
}

impl Fault {
    /// An exchange that failed; `refused` tells the model what a refusal means.
    fn of(e: ExchangeError, refused: &str) -> Fault {
        match e {
            ExchangeError::Refused(_) => Fault::Kept(format!("{refused}: {e}")),
            ExchangeError::Transport(e) => e.into(),
        }
    }
}

impl From<io::Error> for Fault {
    fn from(e: io::Error) -> Fault {
        Fault::Lost(e.to_string())
    }
}

/// One call's push, exec, and pull, a channel each.
async fn bracket(files: &HeldFiles, guest: &mut Booted, command: &str) -> Result<Value, Fault> {
    const NOT_RUN: &str = "the command did not run, and the microVM is as it was; the workspace \
                           could not be copied in";
    const NOT_BACK: &str = "the command ran, but what it did to /workspace could not be copied \
                            back, and is still in the microVM";
    let machine = Arc::clone(&guest.machine);
    let channel = || {
        answered(async {
            let dialed = machine.connect(GUEST_PORT).await;
            dialed.map_err(|e| Fault::Lost(e.to_string()))
        })
    };
    {
        let tar =
            workspace_tar::pack(files.dir()).map_err(|e| Fault::Kept(format!("{NOT_RUN}: {e}")))?;
        let digest = Some(crate::fnv64(&tar));
        if guest.synced != digest {
            // Unknown while the push is under way, which a timeout can cut.
            guest.synced = None;
            let to = channel().await?;
            answered(async {
                let pushed = aio::workspace_push(to, &tar).await;
                pushed.map_err(|e| Fault::of(e, NOT_RUN))
            })
            .await?;
            guest.synced = digest;
        }
    }
    let argv = ["/bin/sh", "-c", command].map(String::from).to_vec();
    let output = aio::exec(channel().await?, argv, KEPT_BYTES).await?;
    let from = channel().await?;
    let tar = answered(async {
        let pulled = aio::workspace_pull(from).await;
        pulled.map_err(|e| Fault::of(e, NOT_BACK))
    })
    .await?;
    // Staged: the workspace is captured after every call, so a truncated tar
    // must leave it untouched, never half replaced.
    let restored = files.replace(|workspace| mount::restore(workspace, &tar));
    restored.map_err(|e| Fault::Kept(format!("{NOT_BACK}: {e}")))?;
    // Of the restored tree and not of `tar`, which can hold what a restore
    // drops. No file tool has run since: the files are held.
    guest.synced = workspace_tar::pack(files.dir())
        .ok()
        .map(|tar| crate::fnv64(&tar));
    // A nonzero exit is an outcome for the model, not an error.
    Ok(json!({
        "exit_code": output.status,
        "stdout": capped(&output.stdout),
        "stderr": capped(&output.stderr),
    }))
}

/// `exchange`, cut at [`GUEST_TIMEOUT`]. Without it a guest that stopped
/// answering costs every later call the runtime's whole timeout, which keeps
/// the VM.
async fn answered<T>(exchange: impl Future<Output = Result<T, Fault>>) -> Result<T, Fault> {
    match tokio::time::timeout(GUEST_TIMEOUT, exchange).await {
        Ok(answer) => answer,
        Err(_) => Err(Fault::Lost(format!(
            "the guest did not answer within {GUEST_TIMEOUT:?}"
        ))),
    }
}

#[cfg(test)]
mod tests;
