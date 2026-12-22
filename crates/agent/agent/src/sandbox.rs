//! The sandbox seam (agent §3.3): the environment an agent's tools run
//! in. The fold never reads it, so losing one never loses the agent (§5.3).

use std::collections::BTreeSet;
use std::path::Path;
use std::sync::Arc;

use actor::BoxFuture;
use serde::Deserialize;
use serde::Serialize;
use serde_json::Value;

use crate::record::AgentId;

/// The capability set a call requires (agent-sandbox §4.1).
///
/// Ordered only so a cap can be a set with a canonical order for the kind
/// digest. A cap is checked by membership, never by `<` (agent-sandbox §4.1).
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub enum Tier {
    Workspace,
    Compute,
    Network,
    Native,
}

/// The `Compute` tier's limits (agent-sandbox §5.2).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ComputeLimits {
    pub memory_bytes: u64,
    pub fuel: u64,
}

impl Default for ComputeLimits {
    fn default() -> ComputeLimits {
        ComputeLimits {
            memory_bytes: 64 * 1024 * 1024,
            fuel: 1_000_000_000,
        }
    }
}

/// A kind's sandbox configuration (§3.3), covered by the kind digest.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct SandboxConfig {
    /// Interpreted by the provider.
    pub image: String,
    /// `None` is exactly the tiers the kind's tools declare (§6.1).
    pub tier_cap: Option<BTreeSet<Tier>>,
    /// The `Network` tier's egress allowlist.
    pub egress: Vec<String>,
    pub compute: ComputeLimits,
}

impl SandboxConfig {
    pub fn image(image: impl Into<String>) -> SandboxConfig {
        SandboxConfig {
            image: image.into(),
            ..SandboxConfig::default()
        }
    }

    pub fn tier_cap(mut self, tiers: impl IntoIterator<Item = Tier>) -> SandboxConfig {
        self.tier_cap = Some(tiers.into_iter().collect());
        self
    }
}

/// A failed open. It fails the calls that needed the sandbox, never the run
/// (§3.3).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SandboxError(pub String);

impl std::fmt::Display for SandboxError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "sandbox open failed: {}", self.0)
    }
}

/// A call's failure (§3.3): journaled as its outcome and shown to the model,
/// so a failing tool never fails the run (§5.1).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub enum ToolError {
    /// The outcome is bounded, not the effect, which may still land (§5.2).
    Timeout,
    /// Cut off before its outcome was recorded; it may or may not have run.
    Interrupted,
    UnknownTool {
        name: String,
    },
    InvalidArguments(String),
    Sandbox(String),
    EnvironmentLost(String),
    Delegation(String),
    /// The node had no room for an environment at `tier` within the
    /// runtime's admission timeout (§3.3). Nothing executed, so the call can
    /// be made again.
    Overloaded {
        tier: Tier,
    },
}

// A model adapter sends this text as the tool result.
impl std::fmt::Display for ToolError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            ToolError::Timeout => f.write_str("tool call timed out"),
            ToolError::Interrupted => {
                f.write_str("tool call interrupted before its outcome was recorded")
            }
            ToolError::UnknownTool { name } => write!(f, "unknown tool: {name}"),
            ToolError::InvalidArguments(e) => write!(f, "invalid arguments: {e}"),
            ToolError::Sandbox(e) => write!(f, "sandbox failure: {e}"),
            ToolError::EnvironmentLost(e) => write!(f, "environment lost: {e}"),
            ToolError::Delegation(e) => write!(f, "delegated run failed: {e}"),
            ToolError::Overloaded { tier } => write!(
                f,
                "no room for a {tier:?} environment on this node: the call did not run, \
                 and can be made again"
            ),
        }
    }
}

/// One activation's environment (§3.3). Boxed futures, so the runtime can
/// hold an `Arc<dyn Sandbox>`.
pub trait Sandbox: Send + Sync + 'static {
    /// Resolve once a call at `tier` would start without waiting for room on
    /// the node, and keep that room for the next call at `tier`
    /// (agent-sandbox §4.3). The runtime awaits it before each call, under
    /// its admission timeout, and a call whose wait runs out executes nothing
    /// (§3.3). The default resolves at once: a provider with no bound has
    /// nothing to wait for.
    fn admit(&self, tier: Tier) -> BoxFuture<'static, Result<(), ToolError>> {
        let _ = tier;
        Box::pin(std::future::ready(Ok(())))
    }

    /// Run one declared tool at its declared tier. The tier travels with the
    /// call because the sandbox is handed no registry.
    fn call(
        &self,
        tier: Tier,
        name: &str,
        input: Value,
    ) -> BoxFuture<'static, Result<Value, ToolError>>;

    /// Run `read`, the runtime's capture of the workspace (§5.2), once, while
    /// nothing of this sandbox replaces the directory's contents. Synchronous,
    /// as the capture is, so an implementation waits out only a replacement
    /// already under way, never a whole call. The default runs it at once,
    /// which is right wherever every tier writes the directory in place.
    fn capture(&self, read: &mut dyn FnMut()) {
        read()
    }

    /// Tear the environment down. Idempotent.
    fn release(&self) -> BoxFuture<'static, ()>;
}

/// Opens a sandbox per activation (§3.3).
pub trait SandboxProvider: Send + Sync + 'static {
    /// Open over `workspace`, the agent's materialized workspace directory.
    /// The directory is the caller's: create it if missing, and never delete
    /// it on release. The runtime drops the future when its open timeout
    /// elapses, and then nothing else releases what a half-done open holds.
    fn open(
        &self,
        agent: &AgentId,
        config: &SandboxConfig,
        workspace: &Path,
    ) -> BoxFuture<'static, Result<Arc<dyn Sandbox>, SandboxError>>;
}
