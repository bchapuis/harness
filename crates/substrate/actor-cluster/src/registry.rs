//! The external registry of registry-based membership (actor-cluster §3.3, §5.4.2).

use actor::BoxFuture;
use actor::NodeId;

/// A registered member's desired state. Absence from the registry means down.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum RegistryState {
    Up,
    Draining,
}

/// One member, stamped with the revision that last changed it.
#[derive(Clone, Copy, Debug)]
pub struct RegistryEntry {
    pub node: NodeId,
    pub state: RegistryState,
    pub revision: u64,
}

/// One consistent read of the whole registry at its global `revision`.
#[derive(Clone, Debug)]
pub struct RegistrySnapshot {
    pub revision: u64,
    pub entries: Vec<RegistryEntry>,
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum RegistryError {
    Unavailable,
}

/// The registry's client (actor-cluster §3.3). Each mutation returns the revision it
/// produced.
pub trait RegistryClient: Send + Sync + 'static {
    fn fetch(&self) -> BoxFuture<'static, Result<RegistrySnapshot, RegistryError>>;

    /// Admit `node` up. Idempotent.
    fn register(&self, node: NodeId) -> BoxFuture<'static, Result<u64, RegistryError>>;

    fn set_state(
        &self,
        node: NodeId,
        state: RegistryState,
    ) -> BoxFuture<'static, Result<u64, RegistryError>>;

    /// Remove `node`; its absence finalizes down.
    fn deregister(&self, node: NodeId) -> BoxFuture<'static, Result<u64, RegistryError>>;
}
