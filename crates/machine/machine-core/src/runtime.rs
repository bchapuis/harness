//! The runtime binding (machine §3.1): how the entity reaches its live machine.
//! Simulation binds [`fake`]; production binds `hosted` (feature `host`), and
//! `relay` carries a channel to a hosted machine from another process.

use std::path::PathBuf;
use std::sync::Arc;

use actor_core::BoxFuture;
use entity::EntityName;

use crate::entity::EgressPolicy;

pub mod fake;
#[cfg(feature = "host")]
pub mod hosted;
#[cfg(feature = "host")]
pub mod relay;

/// A runtime operation failed. One message and no kinds: whatever failed, the
/// entity kills the machine or skips the capture.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RuntimeError(pub String);

impl std::fmt::Display for RuntimeError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

impl From<std::io::Error> for RuntimeError {
    fn from(e: std::io::Error) -> RuntimeError {
        RuntimeError(e.to_string())
    }
}

/// What a boot needs.
#[derive(Clone, Debug)]
pub struct BootSpec {
    /// The image the machine's root starts from. The guest never writes it.
    pub base_image: String,
    /// The directory mounted as the machine's home (machine-host §3.3): the
    /// workspace facet's.
    pub workspace: PathBuf,
    pub vcpus: u8,
    pub mem_mib: u32,
    pub machine: EntityName,
    pub egress: EgressPolicy,
}

/// One live machine (machine §3.1). Dropping it stops the machine.
pub trait MachineRuntime: Send + Sync + 'static {
    /// Idempotent.
    fn kill(&self) -> BoxFuture<'_, ()>;

    /// Make the directory the machine booted over hold the guest's
    /// `/workspace`. A failure leaves the directory unchanged. Only a running
    /// guest answers, so the final capture pulls before it stops the machine.
    fn pull_ws(&self) -> BoxFuture<'_, Result<(), RuntimeError>>;
}

/// A node's runtime binding (machine §3.1), shared by its machines.
pub trait MachineRuntimeProvider: Send + Sync + 'static {
    /// Whether this node can boot `base_image`, with the reason when not.
    fn check_image(&self, base_image: &str) -> Result<(), RuntimeError>;

    /// Boot a machine on a fresh root holding `spec.base_image`'s contents,
    /// its `/workspace` holding `spec.workspace`'s.
    fn boot(
        &self,
        spec: BootSpec,
    ) -> BoxFuture<'static, Result<Arc<dyn MachineRuntime>, RuntimeError>>;
}
