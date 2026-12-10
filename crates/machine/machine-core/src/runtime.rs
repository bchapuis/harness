//! The runtime binding (machine §3.1): how the entity reaches its live machine.
//! Simulation binds [`fake`]; production binds `hosted` (feature `host`).

use std::path::PathBuf;
use std::sync::Arc;

use actor_core::BoxFuture;
use entity::EntityName;

use crate::entity::EgressPolicy;

pub mod fake;
#[cfg(feature = "host")]
pub mod hosted;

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
    /// The disk facet's image. The guest writes it in place.
    pub image: PathBuf,
    pub vcpus: u8,
    pub mem_mib: u32,
    pub machine: EntityName,
    pub egress: EgressPolicy,
}

/// One live machine (machine §3.1). Dropping it stops the machine.
pub trait MachineRuntime: Send + Sync + 'static {
    /// Once this resolves the guest writes nothing to the image until
    /// [`resume`](MachineRuntime::resume).
    fn pause(&self) -> BoxFuture<'_, Result<(), RuntimeError>>;

    fn resume(&self) -> BoxFuture<'_, Result<(), RuntimeError>>;

    /// Idempotent.
    fn kill(&self) -> BoxFuture<'_, ()>;

    /// Replace the guest's `/workspace` with the contents of `ws`.
    fn push_ws(&self, ws: PathBuf) -> BoxFuture<'_, Result<(), RuntimeError>>;

    /// Flush the guest's filesystem and replace the contents of `ws` with the
    /// guest's `/workspace`. A failure leaves `ws` unchanged. Only a running
    /// guest answers, so a capture pulls before it pauses.
    fn pull_ws(&self, ws: PathBuf) -> BoxFuture<'_, Result<(), RuntimeError>>;
}

/// A node's runtime binding (machine §3.1), shared by its machines.
pub trait MachineRuntimeProvider: Send + Sync + 'static {
    /// Boot a machine on `spec.image`.
    fn boot(
        &self,
        spec: BootSpec,
    ) -> BoxFuture<'static, Result<Arc<dyn MachineRuntime>, RuntimeError>>;
}
