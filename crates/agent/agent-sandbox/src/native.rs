//! The `Native` tier (sandbox spec §5.4): `shell`, in the agent's container
//! or microVM. This module holds what the two realizations share and the
//! container; the microVM is [`crate::firecracker`].
//!
//! Either way the workspace is the machine's mount (machine-host §3.3), its
//! home at `/workspace`: a container shares the directory, and a microVM
//! holds a copy that each call moves in and back.
//!
//! A container is shared-kernel confinement: it sees the workspace, no
//! network, and nothing else, but its processes run on the host's kernel, so
//! a multi-tenant deployment should not rely on it alone (§5.4). Docker
//! Desktop's Linux VM on macOS is incidental, not the microVM grade.
//!
//! - The runtime's timeout bounds the outcome, not the effect. Dropping a call
//!   kills the `exec` client, and the process in the container runs on until
//!   release removes the container; `--pids-limit` holds a fork bomb until
//!   then.
//! - The workspace's host path is kept only to compose the mount argument.
//!   The daemon performs the mount, so this crate reads nothing by that path
//!   (S1).
//! - A container gone while the workspace survives is single-tier loss
//!   (sandbox §6): the call fails, the slot is forgotten, and the next call
//!   provisions again under the acquisition already journaled. `machine_host`
//!   tells that case from a failed command by the daemon's own error, which a
//!   command cannot forge.

use std::path::Path;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering;

use agent::OnOrphan;
use agent::Tier;
use agent::ToolDecl;
use agent::ToolError;
use cap_std::fs::Dir;
use machine_host::HostError;
use machine_host::LiveMachine;
use machine_host::MachineKey;
use machine_host::container::ContainerHost;
use machine_host::container::ContainerSpec;
use machine_host::container::LiveContainer;
use serde_json::Value;
use serde_json::json;

use crate::firecracker::FirecrackerConfig;
use crate::firecracker::FirecrackerTier;

/// Fork-bomb guard on the container.
const PIDS_LIMIT: u32 = 512;

/// Names this tier's containers apart from any other consumer's on the host.
const CONTAINER_PREFIX: &str = "agent-sb";

/// How much of the agent id a container's name keeps.
const NAME_PREFIX: usize = 80;

/// Cap on a captured output stream: the journal carries it.
const OUTPUT_CAP: usize = 16 * 1024;

/// The mechanism a deployment chose to run `shell` in.
#[derive(Clone)]
pub(crate) enum Realization {
    /// A container, through this CLI.
    Container(String),
    MicroVm(Arc<FirecrackerConfig>),
}

/// `shell`, as `realization` declares it. The descriptions differ on purpose:
/// the microVM's synchronization is visible to the model, and the kind digest
/// then keeps nodes of different realizations from agreeing. A command is not
/// idempotent, so an orphaned call is interrupted (agent §5.3).
pub(crate) fn shell_tool(realization: &Realization) -> ToolDecl {
    let description = match realization {
        Realization::Container(_) => {
            "Run a POSIX shell command (`/bin/sh -c`) inside the agent's container. The \
             agent workspace is mounted at /workspace (the working directory); there is no \
             network. Returns exit_code, stdout, and stderr."
        }
        Realization::MicroVm(_) => {
            "Run a POSIX shell command (`/bin/sh -c`) inside the agent's microVM. The \
             agent workspace is synchronized to /workspace (the working directory) before \
             the command and back after it; there is no network. Returns exit_code, stdout, \
             and stderr."
        }
    };
    ToolDecl {
        name: "shell".to_string(),
        description: description.to_string(),
        input_schema: json!({
            "type": "object",
            "properties": {
                "command": {"type": "string", "description": "The shell command to run."}
            },
            "required": ["command"]
        }),
        tier: Tier::Native,
        on_orphan: OnOrphan::Interrupt,
        timeout: None,
    }
}

/// One agent's native tier. The container or microVM is provisioned on the
/// first call (sandbox §4.2) and removed on release (S5).
pub(crate) enum Native {
    /// Every call fails with this reason, and nothing is ever provisioned.
    Unconfigured(&'static str),
    Container(ContainerTier),
    MicroVm(FirecrackerTier),
}

impl Native {
    /// `host_workspace` is the canonical path of the directory `dir` holds.
    pub(crate) fn new(
        realization: Option<Realization>,
        image: String,
        agent: &str,
        dir: &Arc<Dir>,
        host_workspace: &Path,
    ) -> Native {
        if image.is_empty() {
            return Native::Unconfigured(
                "native: the kind's SandboxProfile.image is empty; the Native tier needs an \
                 image (a container image, or the microVM's base rootfs) and pulls no default",
            );
        }
        match realization {
            None => Native::Unconfigured(
                "native: this provider names neither a container CLI nor a Firecracker \
                 profile, so it has no native realization to run the image under",
            ),
            Some(Realization::Container(cli)) => {
                Native::Container(ContainerTier::new(cli, image, host_workspace, agent))
            }
            Some(Realization::MicroVm(config)) => Native::MicroVm(FirecrackerTier::new(
                config,
                image,
                Arc::clone(dir),
                host_workspace,
            )),
        }
    }

    pub(crate) async fn call(&self, name: &str, input: &Value) -> Result<Value, ToolError> {
        if name != "shell" {
            return Err(crate::unknown_tool(name));
        }
        let command = input
            .get("command")
            .and_then(Value::as_str)
            .ok_or_else(|| ToolError::InvalidArguments("`command` must be a string".to_string()))?;
        match self {
            Native::Unconfigured(reason) => Err(ToolError::Sandbox(reason.to_string())),
            Native::Container(tier) => tier.run(command).await,
            Native::MicroVm(tier) => tier.run(command).await,
        }
    }

    /// What a `Workspace` or `Compute` call holds while it reads or writes
    /// the directory. Only a microVM's copy needs waiting out: a container
    /// shares the directory, so its calls and theirs overlap freely.
    pub(crate) async fn hold_workspace(&self) -> Option<tokio::sync::RwLockReadGuard<'_, ()>> {
        match self {
            Native::MicroVm(tier) => Some(tier.hold_workspace().await),
            Native::Unconfigured(_) | Native::Container(_) => None,
        }
    }

    /// Idempotent, and awaited: when it returns the environment is gone.
    pub(crate) async fn release(&self) {
        match self {
            Native::Unconfigured(_) => {}
            Native::Container(tier) => tier.release().await,
            Native::MicroVm(tier) => tier.release().await,
        }
    }
}

/// A captured stream as text, cut at a character boundary under the cap.
pub(crate) fn capped(bytes: &[u8]) -> String {
    let text = String::from_utf8_lossy(bytes);
    if text.len() <= OUTPUT_CAP {
        return text.into_owned();
    }
    let mut end = OUTPUT_CAP;
    while !text.is_char_boundary(end) {
        end -= 1;
    }
    format!("{}… [truncated {} bytes]", &text[..end], text.len() - end)
}

pub(crate) struct ContainerTier {
    host: ContainerHost,
    /// The profile's image reference.
    image: String,
    /// For the mount argument only (module docs).
    workspace: PathBuf,
    /// The container's name: a readable prefix of the agent id, then a
    /// digest of the workspace path. The digest makes it unique, since no two
    /// agents share a workspace. A name, so that a container whose
    /// provision was dropped after `run` succeeded can still be removed.
    key: MachineKey,
    /// `tokio`'s mutex, because provisioning awaits under it: two first calls
    /// make one container.
    container: tokio::sync::Mutex<Option<Arc<LiveContainer>>>,
    /// Set before the first CLI invocation. While unset, release starts no
    /// process, so an agent that made no `Native` call can be released
    /// outside a `tokio` runtime.
    attempted: AtomicBool,
}

impl ContainerTier {
    fn new(cli: String, image: String, workspace: &Path, agent: &str) -> ContainerTier {
        let readable: String = agent.chars().take(NAME_PREFIX).collect();
        let digest = crate::fnv64(workspace.display().to_string().as_bytes());
        ContainerTier {
            host: ContainerHost::new(cli, CONTAINER_PREFIX),
            image,
            workspace: workspace.to_path_buf(),
            // No node scope: the workspace path is already local to the node.
            key: MachineKey::unscoped(&format!("{readable}-{digest:016x}")),
            container: tokio::sync::Mutex::new(None),
            attempted: AtomicBool::new(false),
        }
    }

    async fn run(&self, command: &str) -> Result<Value, ToolError> {
        let container = {
            let mut slot = self.container.lock().await;
            match &*slot {
                Some(held) => Arc::clone(held),
                None => Arc::clone(slot.insert(Arc::new(self.provision().await?))),
            }
        };
        match container.exec(&["/bin/sh", "-c", command]).await {
            // A nonzero exit is an outcome for the model, not an error.
            Ok(output) => Ok(json!({
                "exit_code": output.status.code(),
                "stdout": capped(&output.stdout),
                "stderr": capped(&output.stderr),
            })),
            Err(e) => {
                if matches!(e, HostError::Gone(_)) {
                    // Forget the container only if the slot still holds this
                    // one: a concurrent call may already have provisioned its
                    // successor, under the same name.
                    let mut slot = self.container.lock().await;
                    if slot
                        .as_ref()
                        .is_some_and(|held| Arc::ptr_eq(held, &container))
                    {
                        *slot = None;
                    }
                }
                Err(ToolError::Sandbox(format!("native: exec: {e}")))
            }
        }
    }

    async fn provision(&self) -> Result<LiveContainer, ToolError> {
        self.attempted.store(true, Ordering::SeqCst);
        let spec = ContainerSpec::image(self.key.clone(), &self.image)
            // Shared, as every command's home directory. Caches go outside
            // it, where this process's user can write and no capture reads.
            .workspace(&self.workspace)
            .env("XDG_CACHE_HOME", "/tmp/.cache")
            .pids_limit(PIDS_LIMIT)
            // Not the image's own command. 2147483647 seconds, because
            // `busybox` rejects `infinity`.
            .entrypoint("sleep", ["2147483647".to_string()])
            // This process's user: otherwise the files a command creates in
            // the mount are root's on Linux, and the workspace's owner cannot
            // remove them.
            .user(format!(
                "{}:{}",
                rustix::process::getuid().as_raw(),
                rustix::process::getgid().as_raw()
            ));
        self.host
            .start_container(spec)
            .await
            .map_err(|e| ToolError::Sandbox(format!("native: provision: {e}")))
    }

    /// Stops the machine it holds, which latches the handle so that its `Drop`
    /// starts no second removal still in flight when this returns. The sweep
    /// by name is for a provision dropped before it recorded its machine.
    async fn release(&self) {
        if let Some(container) = self.container.lock().await.take() {
            container.stop().await;
        } else if self.attempted.load(Ordering::SeqCst) {
            self.host.remove(&self.key).await;
        }
    }
}
