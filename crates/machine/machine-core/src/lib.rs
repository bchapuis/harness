//! Persistent machines (`docs/machine-spec.md`): a durable, name-addressed
//! lightweight VM as an entity.
//!
//! [`Machine`] is the entity: its commands, its journal, and the capture
//! cadence that makes its home durable. Each boot starts from the machine's
//! base image, so nothing else of a machine is. It reaches its live
//! machine through a [`MachineRuntimeProvider`]: [`fake`] in simulation, and
//! `hosted` (feature `host`) in production, over a `machine-host` mechanism.
//! `relay` (the same feature) carries a channel to a hosted machine's guest
//! from a front door on another host.
//! An [`EgressConfig`] gives a node's machines a network.

mod entity;
// Only the hosted runtime installs egress, but its ruleset tests always run.
#[cfg_attr(not(feature = "host"), allow(dead_code))]
mod net;
mod runtime;

pub use entity::AddKey;
pub use entity::Attach;
pub use entity::Attachment;
pub use entity::Detach;
pub use entity::DetachReason;
pub use entity::DoorPolicy;
pub use entity::DoorPolicyReply;
pub use entity::EgressPolicy;
pub use entity::HomeCaches;
pub use entity::MACHINE_TYPE;
pub use entity::MAX_WS_FILE;
pub use entity::Machine;
pub use entity::MachineError;
pub use entity::MachineEvent;
pub use entity::MachineState;
pub use entity::Provision;
pub use entity::RevokeKey;
pub use entity::SetEgress;
pub use entity::Status;
pub use entity::StatusReply;
pub use entity::WsFileInfo;
pub use entity::WsList;
pub use entity::WsRead;
pub use entity::WsRemove;
pub use entity::WsWrite;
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
