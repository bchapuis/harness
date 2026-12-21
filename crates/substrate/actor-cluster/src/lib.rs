//! The cluster system: [`ClusterSystem`], an
//! [`ActorSystem`](actor::ActorSystem) across nodes, with its membership
//! modes, failure detector, consensus engine, and the utilities built on them.
//! Specified by `docs/actor-cluster-spec.md` and `docs/cluster-utilities-spec.md`.
//!
//! A deployment supplies the seams: a [`Transport`] for [`Frame`]s, a
//! [`MembershipMode`], a [`RaftStorage`] in leader mode, a [`RegistryClient`] in
//! registry mode, and optionally an [`Authorizer`]. The layers above use
//! [`RaftConsensus`] for consensus groups of their own.
//!
//! Every timer and random draw comes from the system's `Clock` and `Entropy`, so
//! the crate runs unchanged under simulation.

mod consensus;
mod membership;
pub mod placement;
mod protocol;
mod raft;
mod registry;
mod router;
mod singleton;
mod system;

pub use consensus::RaftConsensus;
pub use membership::DowningPolicy;
pub use membership::GossipMode;
pub use membership::LeaderMode;
pub use membership::MemberStatus;
pub use membership::Membership;
pub use membership::MembershipCommand;
pub use membership::MembershipError;
pub use membership::MembershipMode;
pub use membership::Reachability;
pub use membership::RegistryMode;
pub use membership::SwimConfig;
pub use protocol::CallId;
pub use protocol::Frame;
pub use protocol::Transport;
pub use protocol::TransportError;
pub use protocol::WIRE;
pub use raft::AppliedVoters;
pub use raft::Committed;
pub use raft::EntryPayload;
pub use raft::GroupId;
pub use raft::MAX_COMMAND_BYTES;
pub use raft::MemoryRaftStorage;
pub use raft::PersistedRaft;
pub use raft::RaftConfig;
pub use raft::RaftEntry;
pub use raft::RaftStorage;
pub use raft::StorageAck;
pub use registry::RegistryClient;
pub use registry::RegistryEntry;
pub use registry::RegistryError;
pub use registry::RegistrySnapshot;
pub use registry::RegistryState;
pub use router::RouteStrategy;
pub use router::Router;
pub use singleton::SingletonProxy;
pub use system::Authorizer;
pub use system::ClusterConfig;
pub use system::ClusterSystem;
