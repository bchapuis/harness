//! Persistent machines (`docs/machine-spec.md`): a durable, name-addressed
//! lightweight VM as an entity.
//!
//! [`Machine`] is the entity: its commands, its journal, and the capture
//! cadence that makes its home durable. Each boot starts from the machine's
//! base image, so nothing else of a machine is. It reaches its live
//! machine through a [`MachineRuntimeProvider`]: [`fake`] in simulation, and
//! `hosted` (feature `host`) in production, over a `machine-host` mechanism.
//! `relay` (the same feature) carries a channel to a hosted machine's guest
//! from a gateway on another host.
//! An [`EgressConfig`] gives a node's machines a network.

mod machine;
// Only the hosted runtime installs egress, but its ruleset tests always run.
#[cfg_attr(not(feature = "host"), allow(dead_code))]
mod net;
mod runtime;

pub use machine::AddKey;
pub use machine::Attach;
pub use machine::Attachment;
pub use machine::Detach;
pub use machine::DetachReason;
pub use machine::EgressPolicy;
pub use machine::GatewayPolicy;
pub use machine::GatewayPolicyReply;
pub use machine::HomeCaches;
pub use machine::MACHINE_TYPE;
pub use machine::MAX_WS_FILE;
pub use machine::Machine;
pub use machine::MachineError;
pub use machine::MachineEvent;
pub use machine::MachineState;
pub use machine::Provision;
pub use machine::RevokeKey;
pub use machine::SetEgress;
pub use machine::Status;
pub use machine::StatusReply;
pub use machine::WorkspaceFileInfo;
pub use machine::WorkspaceList;
pub use machine::WorkspaceRead;
pub use machine::WorkspaceRemove;
pub use machine::WorkspaceWrite;
pub use net::Cidr;
pub use net::EgressConfig;
pub use runtime::BootSpec;
pub use runtime::MachineRuntime;
pub use runtime::MachineRuntimeProvider;
pub use runtime::RuntimeError;
pub use runtime::fake;
#[cfg(feature = "host")]
pub use runtime::hosted;
#[cfg(feature = "host")]
pub use runtime::relay;
