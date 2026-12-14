//! Persistent machines (`docs/machine-spec.md`): a durable, name-addressed
//! lightweight VM as an entity.
//!
//! [`Machine`] is the entity: its commands, its journal, and the capture
//! cadence that makes its home durable. Each boot starts from the machine's
//! base image, so nothing else of a machine is. It reaches its live
//! machine through a [`MachineProvider`]: [`fake`] in simulation, and
//! `hosted` (feature `host`) in production, over a `machine-host` mechanism.
//! `relay` (the same feature) carries a channel to a hosted machine's guest
//! from a gateway on another host.
//! An [`EgressConfig`] gives a node's machines a network.

// Only the hosted provider installs egress, but its ruleset tests always run.
#[cfg_attr(not(feature = "host"), allow(dead_code))]
mod egress;
mod machine;
mod provider;

pub use egress::Cidr;
pub use egress::EgressConfig;
pub use machine::AddKey;
pub use machine::Attach;
pub use machine::Attachment;
pub use machine::Detach;
pub use machine::DetachReason;
pub use machine::EgressPolicy;
pub use machine::GatewayPolicyReply;
pub use machine::ListWorkspace;
pub use machine::MACHINE_TYPE;
pub use machine::MAX_WORKSPACE_FILE_BYTES;
pub use machine::Machine;
pub use machine::MachineError;
pub use machine::MachineEvent;
pub use machine::MachineState;
pub use machine::Provision;
pub use machine::ReadGatewayPolicy;
pub use machine::ReadStatus;
pub use machine::ReadWorkspaceFile;
pub use machine::RemoveWorkspacePath;
pub use machine::RevokeKey;
pub use machine::SetEgress;
pub use machine::StatusReply;
pub use machine::WorkspaceCaches;
pub use machine::WorkspaceFileInfo;
pub use machine::WriteWorkspaceFile;
pub use provider::BootSpec;
pub use provider::MachineProvider;
pub use provider::ProviderError;
pub use provider::RunningMachine;
pub use provider::fake;
#[cfg(feature = "host")]
pub use provider::hosted;
#[cfg(feature = "host")]
pub use provider::relay;
