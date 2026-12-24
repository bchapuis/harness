//! The provider (machine §3.1): how the entity reaches its live machine.
//! Simulation binds [`fake`]; production binds `hosted` (feature `host`), and
//! `relay` carries a channel to a hosted machine from another process.

use std::path::PathBuf;
use std::sync::Arc;

use actor::BoxFuture;
use entity::EntityId;

use crate::ImageId;
use crate::machine::EgressPolicy;

pub mod fake;
#[cfg(feature = "host")]
pub mod hosted;
#[cfg(feature = "host")]
mod images;
#[cfg(feature = "host")]
pub mod relay;

#[cfg(feature = "host")]
pub use images::ImageBytes;
#[cfg(feature = "host")]
pub use images::ImageConfig;
#[cfg(feature = "host")]
pub use images::ImageStore;

/// A provider or running-machine operation failed. One message and no kinds: whatever failed, the
/// entity stops the machine or skips the capture.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ProviderError(pub String);

impl std::fmt::Display for ProviderError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

impl From<std::io::Error> for ProviderError {
    fn from(e: std::io::Error) -> ProviderError {
        ProviderError(e.to_string())
    }
}

/// What a boot needs.
#[derive(Clone, Debug)]
pub struct BootSpec {
    /// The image the machine's root starts from. The guest never writes it.
    pub base_image: ImageId,
    /// The directory mounted as the machine's home (machine-host §3.3): the
    /// workspace facet's.
    pub workspace: PathBuf,
    pub vcpus: u8,
    pub memory_mib: u32,
    pub machine: EntityId,
    pub egress: EgressPolicy,
}

/// A machine a provider runs for a persistent machine (machine §3.1), on its
/// own root. Dropping it stops the machine.
pub trait RunningMachine: Send + Sync + 'static {
    /// Whether the machine still runs: a guest can panic or power itself off.
    /// Bounded in time, and `true` when nobody can say.
    fn alive(&self) -> BoxFuture<'_, bool>;

    /// Idempotent.
    fn stop(&self) -> BoxFuture<'_, ()>;

    /// Make the directory the machine booted over hold the guest's
    /// `/workspace`. A failure leaves the directory unchanged. Only a running
    /// guest answers, so the final capture pulls before it stops the machine.
    fn pull_workspace(&self) -> BoxFuture<'_, Result<(), ProviderError>>;
}

/// Whether a node can boot an image now (machine §3.1).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ImageStatus {
    /// The node has a verified copy of its own.
    Held,
    /// The image store has the image, and the node is copying it.
    Fetching,
}

/// A node's provider (machine §3.1), shared by its machines.
pub trait MachineProvider: Send + Sync + 'static {
    /// Have this node hold `image`: a fetch of one it does not hold begins, and
    /// goes on after the answer. An error, in bounded time, for an image it
    /// cannot get, and once for a fetch that failed since.
    fn prepare_image(
        &self,
        image: &ImageId,
    ) -> BoxFuture<'static, Result<ImageStatus, ProviderError>>;

    /// Boot a machine on a fresh root holding `spec.base_image`'s contents,
    /// its `/workspace` holding `spec.workspace`'s. An image this node does not
    /// hold is an error.
    fn start(
        &self,
        spec: BootSpec,
    ) -> BoxFuture<'static, Result<Arc<dyn RunningMachine>, ProviderError>>;
}
