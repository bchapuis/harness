//! The `Native` tier (agent-sandbox §5.4): `shell`, in the agent's container
//! ([`crate::container`]) or microVM ([`crate::microvm`]). This module holds
//! what the two mechanisms share.
//!
//! Either way the workspace is the machine's mount (machine-host §3.3), its
//! home at `/workspace`: a container shares the directory, and a microVM
//! holds a copy that each call moves in and back.

use std::path::Path;
use std::sync::Arc;

use agent::OnOrphan;
use agent::Tier;
use agent::ToolDecl;
use agent::ToolError;
use cap_std::fs::Dir;
use serde_json::Value;
use serde_json::json;

use crate::container::NativeContainer;
use crate::microvm::MicroVmConfig;
use crate::microvm::NativeMicroVm;

/// Cap on a captured output stream: the journal carries it.
const MAX_OUTPUT_BYTES: usize = 16 * 1024;

/// What the host keeps of each output stream while a microVM's command runs, as
/// the container mechanism does by itself. The rest is read and dropped, so a command that prints without end costs no memory.
pub(crate) const KEPT_BYTES: usize = 256 * 1024;

/// The mechanism a deployment chose to run `shell` in.
#[derive(Clone)]
pub(crate) enum Mechanism {
    /// A container, through this CLI.
    Container(String),
    MicroVm(Arc<MicroVmConfig>),
}

/// `shell`, as `mechanism` declares it. The descriptions differ on purpose:
/// the microVM's synchronization is visible to the model, and the kind digest
/// then keeps nodes of different mechanisms from agreeing. A command is not
/// idempotent, so an orphaned call is interrupted (agent §5.3).
pub(crate) fn shell_tool(mechanism: &Mechanism) -> ToolDecl {
    let description = match mechanism {
        Mechanism::Container(_) => {
            "Run a POSIX shell command (`/bin/sh -c`) inside the agent's container. The \
             agent workspace is mounted at /workspace (the working directory); there is no \
             network. Returns exit_code, stdout, and stderr."
        }
        Mechanism::MicroVm(_) => {
            "Run a POSIX shell command (`/bin/sh -c`) inside the agent's microVM. The \
             agent workspace is synchronized to /workspace (the working directory) before \
             the command and back after it; there is no network. What a background or \
             timed-out command writes to /workspace comes back with the next command, \
             unless another tool changed the workspace first: its version then replaces \
             theirs. Returns exit_code, stdout, and stderr."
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

/// Warm `mechanism` for `image` (agent-sandbox §4.2). A container's mount is
/// the agent's own directory, fixed when the container starts, so no
/// container can be started ahead of its agent: the warm state is the image.
/// A microVM's mount is a copy pushed at each call, but a booted VM holds
/// memory, so the warm state is its root (`crate::microvm`).
pub(crate) fn warm(
    mechanism: Option<Mechanism>,
    image: String,
) -> agent::BoxFuture<'static, Result<(), String>> {
    Box::pin(async move {
        match mechanism {
            _ if image.is_empty() => Ok(()),
            None => Ok(()),
            Some(Mechanism::Container(cli)) => crate::container::warm(cli, &image).await,
            Some(Mechanism::MicroVm(config)) => config.warm(image.into()).await,
        }
    })
}

/// One agent's native tier. The container or microVM is provisioned on the
/// first call (agent-sandbox §4.2) and removed on release (S5).
pub(crate) enum Native {
    /// Every call fails with this reason, and nothing is ever provisioned.
    Unconfigured(&'static str),
    Container(Box<NativeContainer>),
    MicroVm(Box<NativeMicroVm>),
}

impl Native {
    /// `host_workspace` is the canonical path of the directory `dir` holds;
    /// `evicted` is what an eviction marks (`crate::Evicted`).
    pub(crate) fn new(
        mechanism: Option<Mechanism>,
        image: String,
        agent: &str,
        dir: &Arc<Dir>,
        host_workspace: &Path,
        evicted: Arc<crate::Evicted>,
    ) -> Native {
        if image.is_empty() {
            return Native::Unconfigured(
                "native: the kind's SandboxConfig.image is empty; the Native tier needs an \
                 image (a container image, or the microVM's base image) and pulls no default",
            );
        }
        match mechanism {
            None => Native::Unconfigured(
                "native: this provider names neither a container CLI nor a microVM \
                 config, so it has no native mechanism to run the image under",
            ),
            Some(Mechanism::Container(cli)) => Native::Container(Box::new(NativeContainer::new(
                cli,
                image,
                host_workspace,
                agent,
                evicted,
            ))),
            Some(Mechanism::MicroVm(config)) => Native::MicroVm(Box::new(NativeMicroVm::new(
                config,
                image,
                Arc::clone(dir),
                host_workspace,
                evicted,
            ))),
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

    /// Run `read`, the runtime's capture, while nothing replaces the
    /// directory. Only a microVM's pull does.
    pub(crate) fn capture(&self, read: &mut dyn FnMut()) {
        match self {
            Native::MicroVm(tier) => tier.capture(read),
            Native::Unconfigured(_) | Native::Container(_) => read(),
        }
    }

    /// The environment's weight against the node's admission bound
    /// (agent-sandbox §4.3): its memory bound, in MiB.
    pub(crate) fn weight(&self) -> u64 {
        match self {
            Native::Unconfigured(_) => 0,
            Native::Container(_) => u64::from(crate::container::MEMORY_MIB),
            Native::MicroVm(_) => u64::from(crate::microvm::MEMORY_MIB),
        }
    }

    /// Remove the environment if an eviction marked it and nothing has
    /// removed it since.
    pub(crate) async fn teardown_evicted(&self) {
        match self {
            Native::Unconfigured(_) => {}
            Native::Container(tier) => tier.teardown_evicted().await,
            Native::MicroVm(tier) => tier.teardown_evicted().await,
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
    if text.len() <= MAX_OUTPUT_BYTES {
        return text.into_owned();
    }
    let mut end = MAX_OUTPUT_BYTES;
    while !text.is_char_boundary(end) {
        end -= 1;
    }
    // Not how much was cut: the host did not keep it all to count.
    format!(
        "{}… [truncated at {} KiB]",
        &text[..end],
        MAX_OUTPUT_BYTES / 1024
    )
}
