//! The `Native` tier in a Firecracker microVM (sandbox spec §5.4): hardware
//! isolation, one VM per activation, booted on the first `Native` call and
//! killed on release. It builds everywhere and runs on Linux with `/dev/kvm`;
//! elsewhere provisioning fails the call as a `ToolError`.
//!
//! # The workspace travels as a tar stream
//!
//! Firecracker shares no filesystem, so every call is a bracket:
//!
//! 1. **push**: the workspace is packed through its capability handle (S1) and
//!    replaces the guest's `/workspace`;
//! 2. **exec**: `/bin/sh -c <command>` runs in `/workspace`;
//! 3. **pull**: the guest's `/workspace` comes back and replaces the
//!    workspace's contents.
//!
//! The guest's other state lasts for the activation. What a background
//! process writes after its command returns is pulled by a later call. Both
//! directions are capped at [`MAX_TAR`]. Files, directories, relative
//! symlinks, and the executable bit make the round trip; absolute symlinks,
//! hard links, device and fifo nodes, and the `suid`, `sgid`, and sticky bits
//! do not ([`machine_host::ws_sync`]).
//!
//! # The wire protocol, version 1
//!
//! `guest/fc-agent` is the other end. The host connects to the VM's vsock
//! Unix socket and sends `CONNECT 52\n`, which the muxer answers `OK <port>\n`.
//! Every message after that is a frame: a little-endian `u32` length, then
//! that many bytes, JSON unless stated. A connection serves requests in
//! sequence:
//!
//! - `{"op":"ping"}` → `{"ok":true}`
//! - `{"op":"push"}`, then a tar frame → `{"ok":true}`
//! - `{"op":"exec","command":s}` → `{"exit_code":n|null,"stdout":s,"stderr":s}`
//! - `{"op":"pull"}` → `{"ok":true}`, then a tar frame
//!
//! Any reply may be `{"error":s}` instead: the agent could not honor the
//! request, the call fails, and the VM is kept. A transport failure (a refused
//! connection, a short read, a frame over its cap) is single-tier loss
//! (sandbox §6.1): the VM is killed and forgotten, the call fails, and the next
//! call boots another under the acquisition already journaled.
//!
//! As in a container, the runtime's timeout bounds the outcome, not the
//! effect: the guest's process runs on until release.
//!
//! # Known gap: a concurrent workspace write is erased
//!
//! The pull replaces the workspace with a copy the guest took when the call
//! began, and nothing orders a bracket against the other tiers. The runtime
//! overlaps the calls of one step (agent §3.3), so a `write_file` that lands
//! while a `shell` runs returns `Ok`, is journaled, and is then erased by the
//! pull. This breaks sandbox §3.1. A container mounts the directory and is
//! unaffected. Two fixes, neither chosen:
//!
//! - **Serialize writers against the bracket.** A lock per session, shared by
//!   `Workspace` and `Compute` calls and exclusive for a bracket. Small and
//!   plainly correct; a file tool then waits behind a long command.
//! - **Pull a delta.** Apply only the paths the guest changed since the push,
//!   so a write to any other path survives. A path both sides changed needs a
//!   rule, and the guest's copy, finishing later, is the natural winner.
//!
//! Either is testable without KVM against the fake guest of this module's
//! tests: give it an `exec` that blocks, write a host file meanwhile, release
//! it, and assert the file survives the pull. That assertion fails today. The
//! end-to-end check, a `shell` and a `write_file` in one step, belongs in
//! `tests/firecracker.rs`.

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
use machine_host::vsock;
use machine_host::ws_sync;
use machine_host::ws_sync::MAX_TAR;
use serde_json::Value;
use serde_json::json;

use crate::native::capped;

/// The vsock port the guest agent listens on.
const VSOCK_PORT: u32 = 52;

/// Names this tier's control directories apart from the machine's.
const CONTROL_PREFIX: &str = "agent-fc";

/// Cap on a JSON frame, so that a frame header cannot size an allocation.
const MAX_FRAME: usize = 1024 * 1024;

/// How long a boot may take to answer a ping, and how often it is asked.
const READY_TIMEOUT: Duration = Duration::from_secs(10);
const READY_POLL: Duration = Duration::from_millis(100);

const VCPUS: u32 = 1;
const MEM_MIB: u32 = 256;

/// The agent as init, over the root drive. Not configurable: a VM booted any
/// other way never answers a ping. `quiet`, because the serial console is
/// emulated and kernel messages slow the boot; a panic still prints.
const BOOT_ARGS: &str =
    "console=ttyS0 reboot=k panic=1 pci=off quiet root=/dev/vda rw init=/sbin/fc-agent";

/// A node's Firecracker assets, for
/// [`TieredSandboxes::with_firecracker`](crate::TieredSandboxes::with_firecracker).
/// The base rootfs is not among them: it is the profile's `image`, a host path
/// to an ext4 image holding `/sbin/fc-agent`, so that the kind digest covers
/// it (agent §6.2).
pub struct FirecrackerConfig {
    binary: PathBuf,
    kernel: PathBuf,
}

impl FirecrackerConfig {
    /// `binary` is the `firecracker` executable, `kernel` an uncompressed
    /// kernel image.
    pub fn new(binary: impl Into<PathBuf>, kernel: impl Into<PathBuf>) -> FirecrackerConfig {
        FirecrackerConfig {
            binary: binary.into(),
            kernel: kernel.into(),
        }
    }

    /// One root drive, vsock, and no network device (sandbox §1.1).
    fn vm(&self, rootfs: &Path) -> microvm::VmConfig {
        let mut vm = microvm::VmConfig::rooted(&self.binary, &self.kernel, BOOT_ARGS, rootfs);
        vm.vcpus = VCPUS;
        vm.mem_mib = MEM_MIB;
        vm
    }
}

pub(crate) struct FirecrackerTier {
    config: Arc<FirecrackerConfig>,
    /// The profile's image: the path of the base rootfs.
    image: String,
    /// Packs the workspace (S1).
    dir: Arc<Dir>,
    /// Where the pull is restored.
    workspace: PathBuf,
    /// Names the VM's control directory: a digest of the workspace path,
    /// which no two sessions share.
    control_key: String,
    /// `tokio`'s mutex, held for the whole call: provisioning awaits under
    /// it, and two brackets on one VM must not interleave.
    vm: tokio::sync::Mutex<Option<MicroVm>>,
    /// Set before the first boot. While unset, release touches no `tokio`
    /// runtime.
    attempted: AtomicBool,
}

impl FirecrackerTier {
    pub(crate) fn new(
        config: Arc<FirecrackerConfig>,
        image: String,
        dir: Arc<Dir>,
        workspace: &Path,
    ) -> FirecrackerTier {
        let digest = crate::fnv64(workspace.display().to_string().as_bytes());
        FirecrackerTier {
            config,
            image,
            dir,
            workspace: workspace.to_path_buf(),
            control_key: format!("{digest:016x}"),
            vm: tokio::sync::Mutex::new(None),
            attempted: AtomicBool::new(false),
        }
    }

    pub(crate) async fn run(&self, command: &str) -> Result<Value, ToolError> {
        let mut slot = self.vm.lock().await;
        // A VM that exited is single-tier loss now, not a connect timeout
        // later.
        if slot.as_mut().is_some_and(|vm| vm.try_exited().is_some()) {
            kill(&mut slot).await;
        }
        let vsock = match &*slot {
            Some(vm) => vm.vsock_path(),
            None => slot.insert(self.provision().await?).vsock_path(),
        };
        match bracket(&self.dir, &self.workspace, &vsock, command).await {
            Ok(outcome) => Ok(outcome),
            Err(BracketError::Agent(e)) => {
                Err(ToolError::Sandbox(format!("firecracker: agent: {e}")))
            }
            Err(BracketError::Transport(e)) => {
                kill(&mut slot).await;
                Err(ToolError::Sandbox(format!("firecracker: {e}")))
            }
        }
    }

    async fn provision(&self) -> Result<MicroVm, ToolError> {
        self.attempted.store(true, Ordering::SeqCst);
        let fail = |e: String| ToolError::Sandbox(format!("firecracker: provision: {e}"));
        let control = microvm::control_dir(CONTROL_PREFIX, &self.control_key)
            .await
            .map_err(|e| fail(e.to_string()))?;
        // A private copy: the guest writes to its root, and the base serves
        // every later activation.
        let base = PathBuf::from(&self.image);
        let rootfs = control.join("rootfs.ext4");
        tokio::fs::copy(&base, &rootfs)
            .await
            .map_err(|e| fail(format!("rootfs {}: {e}", base.display())))?;
        let mut vm = MicroVm::launch(&self.config.vm(&rootfs), &control)
            .await
            .map_err(|e| fail(e.to_string()))?;
        let vsock = vm.vsock_path();
        vm.wait_ready(READY_TIMEOUT, READY_POLL, || {
            let vsock = vsock.clone();
            async move { ping(&vsock).await.is_ok() }
        })
        .await
        .map_err(|e| fail(e.to_string()))?;
        Ok(vm)
    }

    /// Kills the VM and removes its control directory (S5). Idempotent.
    pub(crate) async fn release(&self) {
        if !self.attempted.load(Ordering::SeqCst) {
            return;
        }
        kill(&mut *self.vm.lock().await).await;
        let control = microvm::control_path(CONTROL_PREFIX, &self.control_key);
        let _ = tokio::fs::remove_dir_all(control).await;
    }
}

async fn kill(slot: &mut Option<MicroVm>) {
    if let Some(mut vm) = slot.take() {
        vm.kill().await;
    }
}

/// Why a bracket failed: the agent refused over a working transport, or the
/// transport failed. Only the second is single-tier loss.
#[derive(Debug)]
enum BracketError {
    Agent(String),
    Transport(String),
}

impl From<std::io::Error> for BracketError {
    fn from(e: std::io::Error) -> BracketError {
        BracketError::Transport(e.to_string())
    }
}

/// One call's push, exec, and pull, over one connection.
async fn bracket(
    dir: &Dir,
    workspace: &Path,
    vsock: &Path,
    command: &str,
) -> Result<Value, BracketError> {
    let tar =
        ws_sync::tar_workspace(dir).map_err(|e| BracketError::Transport(format!("pack: {e}")))?;
    let mut stream = vsock::connect(vsock, VSOCK_PORT).await?;
    vsock::send_json(&mut stream, &json!({"op": "push"})).await?;
    vsock::send_frame(&mut stream, &tar).await?;
    expect_ok(vsock::recv_json(&mut stream, MAX_FRAME).await?)?;
    vsock::send_json(&mut stream, &json!({"op": "exec", "command": command})).await?;
    let outcome = vsock::recv_json(&mut stream, MAX_FRAME).await?;
    if let Some(e) = outcome.get("error").and_then(Value::as_str) {
        return Err(BracketError::Agent(e.to_string()));
    }
    vsock::send_json(&mut stream, &json!({"op": "pull"})).await?;
    expect_ok(vsock::recv_json(&mut stream, MAX_FRAME).await?)?;
    let tar = vsock::recv_frame(&mut stream, MAX_TAR).await?;
    // Staged: the workspace is captured after every call, so a truncated tar
    // must leave it untouched, never half replaced.
    ws_sync::restore_workspace(workspace, &tar)
        .map_err(|e| BracketError::Transport(format!("unpack: {e}")))?;
    let stream_of = |key| {
        capped(
            outcome
                .get(key)
                .and_then(Value::as_str)
                .unwrap_or("")
                .as_bytes(),
        )
    };
    // A nonzero exit is an outcome for the model, not an error.
    Ok(json!({
        "exit_code": outcome.get("exit_code").cloned().unwrap_or(Value::Null),
        "stdout": stream_of("stdout"),
        "stderr": stream_of("stderr"),
    }))
}

fn expect_ok(reply: Value) -> Result<(), BracketError> {
    if reply.get("ok").and_then(Value::as_bool) == Some(true) {
        return Ok(());
    }
    match reply.get("error").and_then(Value::as_str) {
        Some(e) => Err(BracketError::Agent(e.to_string())),
        None => Err(BracketError::Transport(format!(
            "unexpected reply: {reply}"
        ))),
    }
}

async fn ping(vsock: &Path) -> Result<(), BracketError> {
    let mut stream = vsock::connect(vsock, VSOCK_PORT).await?;
    vsock::send_json(&mut stream, &json!({"op": "ping"})).await?;
    expect_ok(vsock::recv_json(&mut stream, MAX_FRAME).await?)
}

#[cfg(test)]
mod tests;
