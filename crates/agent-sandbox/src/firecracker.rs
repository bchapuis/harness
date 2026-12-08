//! The `Native` tier at the microVM grade (sandbox spec §5.4, §5): OS
//! processes inside a Firecracker microVM, one VM per activation,
//! provisioned lazily on the first `Native` call and killed on release.
//!
//! Confinement here is **hardware virtualization**, §5.4's stronger grade:
//! the guest speaks to a virtual machine monitor, not the host kernel. The
//! price is provisioning cost (a boot per activation; snapshot warm pools
//! are not implemented, status §10) and a Linux + `/dev/kvm` host at
//! runtime: this module *builds* everywhere, and its provisioning path
//! fails as a `ToolError` outcome where KVM is absent.
//!
//! ## How the workspace travels: tar over vsock, not a mount
//!
//! Firecracker exposes block devices and vsock, never a shared filesystem,
//! so the bind-mount of the docker fallback has no analogue. Every call
//! brackets the command with a synchronization pair:
//!
//! 1. **push**, the session workspace is walked through its cap-std handle
//!    (S1: the walk cannot represent a path outside it), packed as a tar
//!    stream, and sent to the guest agent, which replaces `/workspace` with
//!    it;
//! 2. **exec**: `/bin/sh -c <command>` runs with `/workspace` as its
//!    working directory;
//! 3. **pull**: the agent tars `/workspace` back, and the host replaces the
//!    workspace's contents with it, again entirely through the handle.
//!
//! The host workspace is therefore authoritative *between* calls (a
//! Workspace-tier write lands in the guest's next call) and the guest's view
//! is authoritative *across* one call. Guest state outside `/workspace`
//! (installed packages, `/tmp`) persists for the activation and dies with
//! it. Effects a backgrounded process makes after the command returns are
//! not pulled until a later call returns. Both tar directions are capped
//! ([`MAX_TAR`]): a workspace beyond the cap fails the call as an outcome,
//! never an unmetered host allocation (the §5.2 stance, applied here).
//!
//! Regular files, directories, relative symlinks, and the executable bit
//! round-trip; absolute symlink targets, hard links, device and fifo nodes,
//! and the suid/sgid/sticky bits deliberately do not. The codec, and the
//! full list, is the shared [`machine_host::ws_sync`] module.
//!
//! ## The wire protocol (v1), mirrored by `guest/fc-agent`
//!
//! The host connects to Firecracker's host-side vsock Unix socket and speaks
//! the muxer's line handshake: `CONNECT 52\n` → `OK <port>\n`. After the
//! handshake, every message is a frame: a `u32` little-endian length, then
//! that many bytes; JSON unless stated. One connection serves any number of
//! sequential requests:
//!
//! - `{"op":"ping"}` → `{"ok":true}`
//! - `{"op":"push"}` + one raw tar frame → `{"ok":true}`
//! - `{"op":"exec","command":s}` → `{"exit_code":n|null,"stdout":s,"stderr":s}`
//! - `{"op":"pull"}` → `{"ok":true}` + one raw tar frame
//!
//! Any reply may instead be `{"error":s}`: an op the agent could not honor,
//! reported over a transport that still works; the call fails as an
//! ordinary outcome and the VM is kept. A *transport* failure (connect
//! refused, short read, frame over cap) is single-tier loss (sandbox spec
//! §6): the VM is killed and forgotten, the call fails as a `ToolError`, and
//! the next call MAY re-provision lazily under the acquisition this
//! activation already journaled. A vanished workspace escalates to
//! `EnvironmentLost` in the provider, as for every tier.
//!
//! Conduct shared with the docker fallback (see `native.rs`): timeouts bound
//! the outcome, not the effect (a dropped call future kills the host-side
//! client; the guest process runs on until release), and native calls need a
//! `tokio` runtime.
//!
//! # Known gap: a concurrent workspace write is erased
//!
//! This grade breaks sandbox spec §3.1 ("calls may overlap"), recorded in its
//! status §10. The bracket replaces the host workspace with the guest's copy, and the
//! guest's copy was packed when the call began:
//!
//! 1. [`FirecrackerTier::run`] takes the VM slot and `exec_bracket` packs the
//!    host workspace (`tar_workspace`) and pushes it into the guest.
//! 2. The command runs in the guest, for as long as the tool's timeout allows.
//! 3. The pull restores the guest's `/workspace` over the host directory
//!    (`restore_workspace`), whole tree, replace-never-merge.
//!
//! The slot serializes microVM calls against each other, but nothing orders
//! them against the provider's other tiers: `TieredSandbox::call` runs a
//! `Workspace` file tool and a `Compute` `run_js` straight against the host
//! directory, taking no lock. The runtime launches every call of a step at once
//! (agent spec §3.3), so one model response asking for `shell` and
//! `write_file` is enough: `write_file` lands on the host during step 2,
//! returns `Ok`, and is journaled; step 3 erases it, and the next capture
//! records the erasure as durable. The Docker grade bind-mounts the directory
//! and has no push or pull, so it is unaffected.
//!
//! Two fixes, not yet chosen:
//!
//! - **Serialize writers against the bracket.** A per-session async `RwLock`
//!   in `TieredSandbox`: `Workspace` and `Compute` calls take it shared, a
//!   microVM bracket takes it exclusive. Small and obviously correct; a file
//!   tool then waits behind a long shell command, up to that tool's timeout.
//! - **Pull a delta, not a tree.** Diff the pulled tar against the pushed one
//!   and apply only the paths the guest changed, so a host write to any other
//!   path survives. Keeps the overlap; needs a rule for a path both sides
//!   changed (the guest's, as the later finisher, is the natural one).
//!
//! Testing either needs no KVM at the bracket level: the fake guest in this
//! module's tests serves the vsock protocol over a Unix socket. Give it an
//! `exec` that blocks until released, write a host file while it blocks,
//! release, and assert the file survives the pull; that assertion fails
//! today. The lock's wiring through `TieredSandbox` needs a provisioned VM,
//! so its end-to-end check (a `shell` and a `write_file` in one step, both
//! effects present after) belongs in `tests/firecracker.rs`, which runs where
//! `/dev/kvm` and the assets exist and skips elsewhere.

use std::path::Path;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering;

use cap_std::fs::Dir;
use agent::ToolError;
use machine_host::microvm::MicroVm;
use machine_host::vsock;
use machine_host::ws_sync::MAX_TAR;
use machine_host::ws_sync::tar_workspace;
use serde_json::Value;
use serde_json::json;
use tokio::net::UnixStream;

use crate::provider::TierStats;
use crate::provider::capped;

/// The vsock port the guest agent listens on; part of the protocol version.
const VSOCK_PORT: u32 = 52;

/// The control-directory prefix ([`machine_host::microvm::control_path`]) for this tier's
/// VMs, distinct from the machine's `harness-machine`.
const CONTROL_PREFIX: &str = "agent-fc";

/// Cap on any single non-tar (JSON) frame: the bound on a malicious or
/// corrupted frame header.
const MAX_FRAME: usize = 1024 * 1024;

/// How long provisioning waits for the guest agent to answer a ping.
const READY_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(10);

const READY_POLL: std::time::Duration = std::time::Duration::from_millis(100);

/// What the model is told `shell` does under the microVM; the rest of the
/// declaration is the provider's `shell_decl`. Distinct from the docker
/// fallback's wording: the sync-around-each-command semantics are
/// model-visible, and the digest difference keeps a mixed-realization
/// cluster from agreeing silently.
pub(crate) const SHELL_DESCRIPTION: &str = "Run a POSIX shell command (`/bin/sh -c`) \
     inside the session's microVM. The session workspace is synchronized to /workspace \
     (the working directory) before the command and back after it; there is no network. \
     Returns exit_code, stdout, and stderr.";

/// Deployment-level Firecracker configuration, handed to
/// [`crate::TieredSandboxes::with_firecracker`]: the node's VMM assets. Which
/// base rootfs a session boots is solely the profile's `image` (agent spec
/// §6.1), a host path to an ext4 containing `/sbin/fc-agent`; keeping
/// it out of this config keeps the choice inside the digest the cluster
/// agrees on.
#[derive(Clone, Debug)]
pub struct FirecrackerConfig {
    /// The `firecracker` executable.
    pub binary: PathBuf,
    /// An uncompressed kernel image (`vmlinux`).
    pub kernel: PathBuf,
    /// vCPUs per VM.
    pub vcpus: u32,
    /// Guest memory in MiB.
    pub mem_mib: u32,
}

impl FirecrackerConfig {
    pub fn new(binary: impl Into<PathBuf>, kernel: impl Into<PathBuf>) -> FirecrackerConfig {
        FirecrackerConfig {
            binary: binary.into(),
            kernel: kernel.into(),
            vcpus: 1,
            mem_mib: 256,
        }
    }
}

/// Kernel boot arguments: the agent as init with the rootfs on `/dev/vda`.
/// Not a knob: the tier only works with the agent as PID 1, so exposing this
/// would let a deployment boot a VM that never answers a ping. `quiet`: the
/// serial console is an emulated device, so kernel chatter measurably slows
/// the boot; panics still print.
const BOOT_ARGS: &str =
    "console=ttyS0 reboot=k panic=1 pci=off quiet root=/dev/vda rw init=/sbin/fc-agent";

/// The shared boot document's inputs ([`machine_host::microvm::config_json`]) for this
/// tier: the agent as init over one root drive, vsock on, no network (a
/// sandboxed guest has no NIC by construction, sandbox spec §1.1).
fn vm_config(config: &FirecrackerConfig, rootfs: &Path) -> machine_host::microvm::VmConfig {
    let mut vm =
        machine_host::microvm::VmConfig::rooted(&config.binary, &config.kernel, BOOT_ARGS, rootfs);
    vm.vcpus = config.vcpus;
    vm.mem_mib = config.mem_mib;
    vm
}

/// One session's native tier at the microVM grade: a VM provisioned lazily
/// on the first `Native` call (sandbox spec §4.3 item 2), killed on release
/// (S5).
pub(crate) struct FirecrackerTier {
    config: Arc<FirecrackerConfig>,
    /// The profile's `image`: the base-rootfs path a session boots.
    image: String,
    /// The workspace's capability handle, for the pack half of the tar sync:
    /// the walk goes through it (S1).
    dir: Arc<Dir>,
    /// The workspace's host path, for the staged restore
    /// ([`machine_host::ws_sync::restore_workspace`]).
    ws: PathBuf,
    /// The digest key naming this VM's control directory
    /// ([`machine_host::microvm::control_path`]), so two providers holding the same
    /// session id never contend.
    control_key: String,
    /// The VM slot. tokio's mutex, held across the whole call: provisioning
    /// awaits inside it, and one VM serves one push/exec/pull bracket at a
    /// time; the sync pair must not interleave between concurrent calls.
    vm: tokio::sync::Mutex<Option<MicroVm>>,
    /// Whether provisioning was ever attempted, letting `release` return
    /// before touching any `tokio` API when no Native call ever ran.
    attempted: AtomicBool,
    stats: TierStats,
}

impl FirecrackerTier {
    pub(crate) fn new(
        config: Arc<FirecrackerConfig>,
        image: String,
        dir: Arc<Dir>,
        host_workspace: &Path,
        stats: TierStats,
    ) -> FirecrackerTier {
        let digest = crate::fnv64(host_workspace.display().to_string().as_bytes());
        let control_key = format!("{digest:016x}");
        FirecrackerTier {
            config,
            image,
            dir,
            ws: host_workspace.to_path_buf(),
            control_key,
            vm: tokio::sync::Mutex::new(None),
            attempted: AtomicBool::new(false),
            stats,
        }
    }

    /// Run one `shell` command in the session's microVM.
    pub(crate) async fn run(&self, command: &str) -> Result<Value, ToolError> {
        let mut slot = self.vm.lock().await;
        if let Some(vm) = slot.as_mut() {
            // A VM that exited behind our back is single-tier loss now, not
            // a connect timeout later.
            if vm.try_exited().is_some() {
                self.teardown(&mut slot).await;
            }
        }
        if slot.is_none() {
            *slot = Some(self.provision().await?);
        }
        let vsock = slot.as_ref().expect("provisioned above").vsock_path();
        match exec_bracket(&self.dir, &self.ws, &vsock, command).await {
            Ok(outcome) => Ok(outcome),
            Err(BracketError::Agent(e)) => {
                Err(ToolError::Sandbox(format!("firecracker: agent: {e}")))
            }
            Err(BracketError::Transport(e)) => {
                // Single-tier loss (sandbox spec §6): kill and forget; the
                // next call MAY re-provision under the journaled acquisition.
                self.teardown(&mut slot).await;
                Err(ToolError::Sandbox(format!("firecracker: {e}")))
            }
        }
    }

    /// Boot the session's microVM (lazily, on the first call that carries
    /// the tier: sandbox spec §4.3 item 2).
    async fn provision(&self) -> Result<MicroVm, ToolError> {
        self.attempted.store(true, Ordering::SeqCst);
        let fail = |e: String| ToolError::Sandbox(format!("firecracker: provision: {e}"));
        let control = machine_host::microvm::control_dir(CONTROL_PREFIX, &self.control_key)
            .await
            .map_err(|e| fail(e.to_string()))?;
        // Each VM boots a private copy of the base rootfs: the guest writes
        // to its root, and the base must serve every later activation.
        let base = PathBuf::from(&self.image);
        let rootfs = control.join("rootfs.ext4");
        tokio::fs::copy(&base, &rootfs)
            .await
            .map_err(|e| fail(format!("rootfs {}: {e}", base.display())))?;
        let mut vm = MicroVm::launch(&vm_config(&self.config, &rootfs), &control)
            .await
            .map_err(|e| fail(e.to_string()))?;
        let vsock = vm.vsock_path();
        vm.wait_ready(READY_TIMEOUT, READY_POLL, || {
            let vsock = vsock.clone();
            async move { ping(&vsock).await.is_ok() }
        })
        .await
        .map_err(|e| fail(e.to_string()))?;
        self.stats.count_native_built();
        Ok(vm)
    }

    /// Kill and forget the VM under an already-held slot lock.
    async fn teardown(&self, slot: &mut Option<MicroVm>) {
        if let Some(mut vm) = slot.take() {
            vm.kill().await;
        }
    }

    /// Kill the VM and remove the control directory (S5). Idempotent.
    pub(crate) async fn release(&self) {
        if !self.attempted.load(Ordering::SeqCst) {
            return;
        }
        let mut slot = self.vm.lock().await;
        self.teardown(&mut slot).await;
        let _ = tokio::fs::remove_dir_all(machine_host::microvm::control_path(
            CONTROL_PREFIX,
            &self.control_key,
        ))
        .await;
    }
}

/// Why a push/exec/pull bracket failed: the agent answering with an error
/// over a working transport, or the transport itself (module docs, only the
/// latter is single-tier loss).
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

/// One call's push → exec → pull bracket over one connection (module docs).
async fn exec_bracket(
    dir: &Dir,
    ws: &Path,
    vsock: &Path,
    command: &str,
) -> Result<Value, BracketError> {
    let tar = tar_workspace(dir).map_err(|e| BracketError::Transport(format!("pack: {e}")))?;
    let mut stream = connect(vsock).await?;
    vsock::send_json(&mut stream, &json!({"op": "push"})).await?;
    vsock::send_frame(&mut stream, &tar).await?;
    expect_ok(recv_json(&mut stream).await?)?;
    vsock::send_json(&mut stream, &json!({"op": "exec", "command": command})).await?;
    let outcome = recv_json(&mut stream).await?;
    if let Some(e) = outcome.get("error").and_then(Value::as_str) {
        return Err(BracketError::Agent(e.to_string()));
    }
    vsock::send_json(&mut stream, &json!({"op": "pull"})).await?;
    expect_ok(recv_json(&mut stream).await?)?;
    let tar = vsock::recv_frame(&mut stream, MAX_TAR).await?;
    // Staged, two-phase: the workspace is durably captured after every call,
    // so a truncated guest tar must leave it untouched, never half-cleared.
    machine_host::ws_sync::restore_workspace(ws, &tar)
        .map_err(|e| BracketError::Transport(format!("unpack: {e}")))?;
    // A nonzero exit is an outcome the model reacts to, not an error.
    Ok(json!({
        "exit_code": outcome.get("exit_code").cloned().unwrap_or(Value::Null),
        "stdout": capped(outcome.get("stdout").and_then(Value::as_str).unwrap_or("").as_bytes()),
        "stderr": capped(outcome.get("stderr").and_then(Value::as_str).unwrap_or("").as_bytes()),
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

/// Connect to the guest agent: the shared muxer handshake, at [`VSOCK_PORT`].
async fn connect(uds: &Path) -> Result<UnixStream, std::io::Error> {
    vsock::connect(uds, VSOCK_PORT).await
}

async fn recv_json(stream: &mut UnixStream) -> Result<Value, std::io::Error> {
    vsock::recv_json(stream, MAX_FRAME).await
}

async fn ping(uds: &Path) -> Result<(), std::io::Error> {
    let mut stream = connect(uds).await?;
    vsock::send_json(&mut stream, &json!({"op": "ping"})).await?;
    let reply = recv_json(&mut stream).await?;
    if reply.get("ok").and_then(Value::as_bool) == Some(true) {
        Ok(())
    } else {
        Err(std::io::Error::other(format!("ping reply: {reply}")))
    }
}

#[cfg(test)]
mod tests;
